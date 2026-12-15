use std::{
    collections::HashMap,
    future::Future,
    io,
    pin::Pin,
    sync::Arc as StdArc,
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
    task::{Context, Poll},
    time::Duration,
};

use log::trace;
use rclite::Arc;

use std::io::BufReader;

use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf},
    net::{TcpListener, TcpStream},
};

use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio_rustls::TlsAcceptor;

use crate::core::{
    database::Database,
    database::catalog::{DatabaseCatalog, DatabaseStatement, parse_database_statement},
    db_type::DbType,
    mvcc::transaction::TxId,
    row::row::Row,
    rql::{
        lexer_query::row_fetch_from_select_query, lexer_s1::QueryPurpose,
        lexer_s1::recognize_query_purpose,
    },
};
use crate::pg_params::{BoundParam, inline_params};

mod param_infer;
mod view_statements;
mod sequence_statements;
mod column_origins;
mod type_resolver;
mod error_position;
mod undefined_names;
mod type_statements;
mod routine_statements;
mod trigger_exec;
mod merge_exec;
mod declared_partition_statements;
mod partition_aggregates;
#[cfg(feature = "logical_replication")]
mod logical_replication;
mod copy;
pub(crate) mod notify;
mod explain;
mod temp_tables;
mod session_values;
mod advisory;
mod pg_dump;
mod sql_prepare;
pub(crate) mod privilege_statements;
mod ssi_hint;
#[cfg(test)]
mod prepared_partition_tests;
mod statement_intern;
mod large_values;
mod learned_write;
/// How many prepared writes ran from a learned template (tests read it).
pub use learned_write::RUNS as LEARNED_WRITE_RUNS;
#[cfg(test)]
mod owner_tests;
#[cfg(test)]
mod roles_tests;
#[cfg(test)]
mod schema_view_tests;
#[cfg(test)]
mod table_lock_tests;
#[cfg(test)]
mod ddl_lock_tests;
#[cfg(test)]
mod ddl_rewrite_tests;
#[cfg(test)]
mod temp_relation_tests;
#[cfg(test)]
mod block_error_tests;
#[cfg(test)]
mod feature_round_tests;
#[cfg(all(test, feature = "search"))]
mod search_tests;
#[cfg(all(test, feature = "vector"))]
mod vector_recall_tests;
#[cfg(all(test, feature = "vector"))]
mod vector_filter_tests;
#[cfg(all(test, feature = "vector"))]
mod vector_arith_tests;
#[cfg(test)]
mod engine_bug_tests;
#[cfg(test)]
mod correlated_subquery_tests;
#[cfg(test)]
mod direct_fill_tests;
#[cfg(test)]
mod cross_join_order_tests;
#[cfg(test)]
mod quoted_table_name_tests;
#[cfg(test)]
mod statement_memory_tests;
#[cfg(all(test, feature = "logical_replication"))]
mod durable_slot_tests;
#[cfg(test)]
mod backfill_reclaimed_tests;
#[cfg(test)]
mod debezium_queries_tests;
#[cfg(test)]
mod derived_pushdown_tests;
#[cfg(test)]
mod vacuum_snapshot_tests;
#[cfg(test)]
mod shape_repair_tests;
mod fixed_rows;
mod native_session;
#[cfg(test)]
mod native_retag_tests;
#[cfg(feature = "db_branching")]
mod branch_merge;
/// The parent's record of keys a branch merge renumbered (`branch_merge`).
#[cfg(feature = "db_branching")]
pub const KEYMAP_TABLE_NAME: &str = branch_merge::KEYMAP_TABLE;
#[cfg(all(test, feature = "db_branching"))]
mod branch_tests;
#[cfg(any(feature = "mysql_wire", feature = "mssql_wire", feature = "sharding"))]
pub(crate) mod proxied;

/// Makes this server a front-end node (sharding-plan.md B4.7): its MySQL and
/// SQL Server sessions run on the cluster behind `gateway` (`host:port` of
/// its PostgreSQL listener), logged in as each client's role. Once, at
/// start.
#[cfg(any(feature = "mysql_wire", feature = "mssql_wire"))]
pub fn set_frontend_upstream(gateway: String) -> Result<(), String> {
    proxied::set_upstream(gateway)
}
mod wire_out;

pub(crate) use native_session::{NativeSession, NativeTemplate, NativeTextStep, begins_with_data_verb as native_begins_with_data_verb};
pub(crate) use native_session::is_transaction_control as native_session_is_transaction_control;
pub use native_session::{set_native_role_fast_path, NATIVE_ROLE_FAST_PATH_TAKEN};
#[cfg(test)]
pub(crate) use native_session::{
    SIMPLE_QUERY_PREFIX as NATIVE_SIMPLE_QUERY_PREFIX, SimpleOptions as NativeSimpleOptions,
    parse_simple as native_parse_simple,
};
pub(crate) use native_session::{
    split_cancelable as native_split_cancelable,
    DATABASE_PREFIX as NATIVE_DATABASE_PREFIX, MARK as NATIVE_MARK, ROLE_PREFIX as NATIVE_ROLE_PREFIX,
    NOTICES_PREFIX as NATIVE_NOTICES_PREFIX, NOTICES_ANSWER as NATIVE_NOTICES_ANSWER,
    answer_marked as native_answer_marked,
    simple_complete as native_simple_complete, simple_error as native_simple_error,
    engine_notices_answer as native_engine_notices_answer, with_notices as native_with_notices,
};

/// Start a minimal PostgreSQL wire-protocol server (pgwire).
///
/// This is **not** a full PostgreSQL implementation; it supports the v3 protocol
/// enough for `psql` and most simple drivers to connect using the *simple query*
/// path, and it forwards a subset of SQL to RasterizedDB's query engine.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TlsMode {
    Disable,
    Prefer,
    Require,
}

/// How connections authenticate.
#[derive(Clone, Debug)]
pub struct AuthConfig {
    pub method: crate::auth::AuthMethod,
    /// Role created when the catalogue is empty, so a fresh database can be
    /// connected to at all.
    pub bootstrap_user: String,
    /// Password for that role. `None` leaves it usable only under `trust`,
    /// rather than making it a passwordless superuser.
    pub bootstrap_password: Option<String>,
}

impl Default for AuthConfig {
    fn default() -> Self {
        Self {
            // The method every modern driver negotiates, and the only one here
            // that never puts a replayable secret on the wire.
            method: crate::auth::AuthMethod::ScramSha256,
            bootstrap_user: "rasterized".to_string(),
            bootstrap_password: None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct TlsConfig {
    pub mode: TlsMode,
    /// PEM certificate chain path (optional; if missing, a self-signed cert is generated)
    pub cert_path: Option<String>,
    /// PEM private key path (optional; if missing, a self-signed cert is generated)
    pub key_path: Option<String>,
}

/// Server-wide bounds on connections, and the defaults a new session's idle
/// timeouts start from.
///
/// Every limit here exists because the absence of it let one misbehaving
/// client take something from all the others: file descriptors held by
/// sockets that never finish their handshake, a connection count with no
/// ceiling, or a transaction left open by a client that went away without
/// closing its socket — which holds back reclamation for the whole database.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ConnectionLimits {
    /// Sessions served at once. A connection over this answers its startup
    /// with `53300` ("sorry, too many clients already"), as PostgreSQL's
    /// does. Zero is refused at start-up rather than read as "unlimited": an
    /// unbounded count is the failure this exists to prevent.
    pub max_connections: usize,
    /// How long a connection has, from accept, to finish its startup packet,
    /// any TLS negotiation and authentication. PostgreSQL's
    /// `authentication_timeout`. Zero is refused at start-up.
    pub handshake_timeout: Duration,
    /// The `idle_in_transaction_session_timeout` a session starts with and
    /// `RESET` returns to. Zero disables it, as in PostgreSQL.
    pub idle_in_transaction_session_timeout: Duration,
    /// The `idle_session_timeout` a session starts with and `RESET` returns
    /// to. Zero disables it, as in PostgreSQL.
    pub idle_session_timeout: Duration,
}

impl Default for ConnectionLimits {
    fn default() -> Self {
        Self {
            // PostgreSQL's 100, with headroom: pools here are commonly sized
            // per service, and several services share one server.
            max_connections: 500,
            // PostgreSQL's `authentication_timeout` default.
            handshake_timeout: Duration::from_secs(60),
            idle_in_transaction_session_timeout: Duration::ZERO,
            idle_session_timeout: Duration::ZERO,
        }
    }
}

impl ConnectionLimits {
    /// Refuses the settings that would quietly remove a bound.
    fn validate(&self) -> io::Result<()> {
        if self.max_connections == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "max_connections must be at least 1 (an unlimited connection count is not supported)",
            ));
        }
        if self.handshake_timeout.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "the handshake (authentication) timeout must be greater than zero",
            ));
        }
        for (name, value) in [
            (
                "idle_in_transaction_session_timeout",
                self.idle_in_transaction_session_timeout,
            ),
            ("idle_session_timeout", self.idle_session_timeout),
        ] {
            if value.as_millis() > i32::MAX as u128 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("{} is larger than {} ms", name, i32::MAX),
                ));
            }
        }
        Ok(())
    }

    /// These limits with `max_connections` brought within the process's
    /// descriptor limit, raising the soft limit first if the hard one allows.
    ///
    /// The cap exists so that a flood of clients is told `53300` instead of
    /// running the process out of descriptors. A cap the descriptor limit
    /// cannot hold defeats that twice over: `accept()` starts failing with
    /// `EMFILE` before anyone is refused, so new clients wait in the backlog,
    /// and the engine's own opens — a new table file, a WAL rollover, a
    /// checkpoint — fail inside sessions that were already admitted. A
    /// systemd unit's usual soft limit of 1024 runs out at about 480 sessions,
    /// under the default cap of 500 and before the engine's files are counted.
    ///
    /// Lowering the cap is logged as a warning, and `SHOW max_connections`
    /// reports the value in effect, so an operator can see they did not get
    /// what they asked for.
    fn fit_to_descriptor_limit(self) -> Self {
        #[cfg(unix)]
        {
            let mut limit = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
            // SAFETY: a valid out-pointer to an `rlimit`.
            if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } != 0 {
                log::warn!(
                    "pgwire could not read the descriptor limit ({}); max_connections {} \
                     is not checked against it",
                    io::Error::last_os_error(),
                    self.max_connections
                );
                return self;
            }
            let (soft, hard) = (limit.rlim_cur as u64, limit.rlim_max as u64);
            let plan = plan_descriptors(self.max_connections, soft, hard);
            let mut in_effect = soft;
            if let Some(raise_to) = plan.raise_soft_to {
                let raised = libc::rlimit {
                    rlim_cur: raise_to as libc::rlim_t,
                    rlim_max: limit.rlim_max,
                };
                // SAFETY: a valid pointer to an `rlimit`; a soft limit at or
                // below the hard one is always permitted.
                if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &raised) } == 0 {
                    log::info!(
                        "pgwire raised the open-file soft limit from {} to {} for \
                         max_connections {}",
                        soft,
                        raise_to,
                        self.max_connections
                    );
                    in_effect = raise_to;
                } else {
                    log::warn!(
                        "pgwire could not raise the open-file soft limit from {} to {}: {}",
                        soft,
                        raise_to,
                        io::Error::last_os_error()
                    );
                }
            }
            let max_connections = connections_within(self.max_connections, in_effect);
            if max_connections < self.max_connections {
                log::warn!(
                    "pgwire max_connections lowered from {} to {}: the open-file limit is {} \
                     (hard {}), and each connection can hold {} descriptors with {} kept for \
                     the engine. Raise LimitNOFILE / ulimit -n to serve more.",
                    self.max_connections,
                    max_connections,
                    in_effect,
                    hard,
                    FDS_PER_CONNECTION,
                    RESERVED_SERVER_FDS
                );
            }
            Self { max_connections, ..self }
        }
        #[cfg(not(unix))]
        {
            self
        }
    }
}

/// Descriptors kept out of the connection budget for everything else the
/// process opens: table files and their sidecars, the WAL, checkpoint files,
/// the listener. The same reserve `rastcp`'s server keeps.
const RESERVED_SERVER_FDS: u64 = 256;

/// What one unit of `max_connections` can cost in descriptors. An admitted
/// session holds its socket and the duplicate `PEER_WATCH` peeks on, and the
/// refusals in flight, capped at the same count, each hold the same two.
const FDS_PER_CONNECTION: u64 = 4;

/// How [`ConnectionLimits::fit_to_descriptor_limit`] meets a requested cap.
#[derive(Debug, PartialEq, Eq)]
struct DescriptorPlan {
    /// The soft limit to ask for, when the current one is short and the hard
    /// one leaves room to raise it.
    raise_soft_to: Option<u64>,
    /// The cap if that raise succeeds (or none was needed).
    max_connections: usize,
}

/// The descriptors `requested` connections need, and what to do about a soft
/// limit that is short of them.
///
/// The soft limit is raised only as far as the cap needs, never to the hard
/// limit wholesale: anything else in the process that still uses `select()`
/// breaks on a descriptor above 1024, so a larger table is not free.
fn plan_descriptors(requested: usize, soft: u64, hard: u64) -> DescriptorPlan {
    let needed = (requested as u64)
        .saturating_mul(FDS_PER_CONNECTION)
        .saturating_add(RESERVED_SERVER_FDS);
    let raise_soft_to = (soft < needed && hard > soft).then(|| needed.min(hard));
    DescriptorPlan {
        raise_soft_to,
        max_connections: connections_within(requested, raise_soft_to.unwrap_or(soft)),
    }
}

/// `requested`, lowered to what a soft limit of `soft` descriptors can hold,
/// and never below one: a server that admits nobody is not a working server,
/// and the warning says why it may still run short.
fn connections_within(requested: usize, soft: u64) -> usize {
    let budget = soft.saturating_sub(RESERVED_SERVER_FDS) / FDS_PER_CONNECTION;
    (requested as u64).min(budget).max(1) as usize
}

pub async fn start_pgwire(
    database: Arc<Database>,
    addr: &str,
    port: u16,
    tls: TlsConfig,
) -> io::Result<()> {
    start_pgwire_with_auth(database, addr, port, tls, AuthConfig::default()).await
}

/// Serves one already-open database, reachable under the name it carries.
///
/// For embedding a single database behind the wire protocol. A server with
/// several databases starts from [`start_pgwire_with_catalog`].
pub async fn start_pgwire_with_auth(
    database: Arc<Database>,
    addr: &str,
    port: u16,
    tls: TlsConfig,
    auth: AuthConfig,
) -> io::Result<()> {
    let catalog = DatabaseCatalog::single(database);
    start_pgwire_with_catalog(catalog, addr, port, tls, auth).await
}

/// Serves every database in `catalog`, each connection being routed by the
/// name in its startup packet.
pub async fn start_pgwire_with_catalog(
    catalog: Arc<DatabaseCatalog>,
    addr: &str,
    port: u16,
    tls: TlsConfig,
    auth: AuthConfig,
) -> io::Result<()> {
    start_pgwire_with_limits(catalog, addr, port, tls, auth, ConnectionLimits::default()).await
}

/// The shortest and longest pause after a failed `accept()`.
///
/// The failures worth pausing for are the process or the system running out
/// of descriptors or memory, which a retry in the same instant cannot fix and
/// which a tight retry loop makes worse by spinning a core while the sessions
/// that would free a descriptor need it.
const ACCEPT_BACKOFF_MIN: Duration = Duration::from_millis(50);
const ACCEPT_BACKOFF_MAX: Duration = Duration::from_secs(1);

/// How often the accept loop repeats a warning about the same condition. A
/// connection storm can produce one per accepted socket, and a log line per
/// socket is how a storm fills the root disk with syslog.
const ACCEPT_WARN_INTERVAL: Duration = Duration::from_secs(10);

/// [`start_pgwire_with_catalog`], with explicit connection limits.
///
/// Returns an error only when the listener could not start — the limits are
/// invalid, the port is taken, the certificate is unreadable. A failed
/// `accept()` is retried, never returned.
pub async fn start_pgwire_with_limits(
    catalog: Arc<DatabaseCatalog>,
    addr: &str,
    port: u16,
    tls: TlsConfig,
    auth: AuthConfig,
    limits: ConnectionLimits,
) -> io::Result<()> {
    let listen = PgListen {
        tcp: Some((addr.to_string(), port)),
        socket: None,
    };
    start_pgwire_on(catalog, listen, tls, auth, limits).await
}

/// Where the PostgreSQL protocol is served: a TCP address, a unix socket, or
/// both. One server either way — one connection limit, one shutdown.
#[derive(Clone, Debug)]
pub struct PgListen {
    /// `(address, port)`; `None` opens no TCP port at all.
    pub tcp: Option<(String, u16)>,
    pub socket: Option<PgSocket>,
}

/// The PostgreSQL protocol on a unix socket, named as every PostgreSQL client
/// expects to find it: `<dir>/.s.PGSQL.<port>`. libpq, tokio-postgres and the
/// rest connect with `host=<dir> port=<port>`.
///
/// No TLS on it: an `SSLRequest` is answered "no" whatever `--pg-tls` says,
/// as PostgreSQL does, and libpq never asks on a socket anyway. Who may
/// connect is decided by the file's permissions and group.
#[derive(Clone, Debug)]
pub struct PgSocket {
    pub dir: std::path::PathBuf,
    /// The port in the file name. The TCP port when there is one, so a
    /// client's `port=` means the same server either way.
    pub port: u16,
    pub mode: u32,
    pub group: Option<u32>,
    /// How callers on the socket authenticate; `None` uses the TCP method.
    /// [`crate::auth::AuthMethod::Peer`] is offered here and nowhere else.
    pub method: Option<crate::auth::AuthMethod>,
}

impl PgSocket {
    /// The socket file: `<dir>/.s.PGSQL.<port>`.
    pub fn path(&self) -> std::path::PathBuf {
        self.dir.join(format!(".s.PGSQL.{}", self.port))
    }

    /// Whether users outside the file's owner and group can connect.
    pub fn admits_others(&self) -> bool {
        self.mode & 0o007 != 0
    }
}

/// Serves the PostgreSQL protocol on the TCP address, the unix socket, or
/// both, that `listen` describes. See [`start_pgwire_with_limits`] for what is
/// returned.
pub async fn start_pgwire_on(
    catalog: Arc<DatabaseCatalog>,
    listen: PgListen,
    tls: TlsConfig,
    auth: AuthConfig,
    limits: ConnectionLimits,
) -> io::Result<()> {
    if listen.tcp.is_none() && listen.socket.is_none() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "the PostgreSQL protocol has neither a TCP address nor a unix socket to serve",
        ));
    }

    let limits = prepare_pgwire(&catalog, &auth, limits).await?;

    // The socket's own authentication, checked and its roles prepared before
    // anything is bound.
    let socket_auth = match listen.socket.as_ref() {
        Some(socket) => Some(prepare_socket(&catalog, &auth, socket).await?),
        None => None,
    };

    // The socket first: it is the likelier refusal (a live server on the
    // path, a file that is not a socket), and refusing it should not leave a
    // TCP port bound behind.
    #[cfg(unix)]
    let unix = match (listen.socket.as_ref(), socket_auth) {
        (Some(socket), Some(socket_auth)) => {
            let (listener, file) =
                rastcp::net::SocketFile::bind(&socket.path(), socket.mode, socket.group)
                    .map_err(|e| io::Error::other(e.to_string()))?;
            Some(UnixSide {
                listener: tokio::net::UnixListener::from_std(listener)?,
                file,
                auth: socket_auth,
            })
        }
        _ => None,
    };
    #[cfg(not(unix))]
    if listen.socket.is_some() {
        let _ = socket_auth;
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "unix sockets are not supported on this platform",
        ));
    }

    let tcp = match listen.tcp {
        Some((addr, port)) => {
            LISTEN_PORT.store(port, Ordering::Relaxed);
            Some(TcpListener::bind(format!("{}:{}", addr, port)).await?)
        }
        None => None,
    };

    serve_pgwire(
        catalog,
        PgListeners {
            tcp,
            #[cfg(unix)]
            unix,
        },
        tls,
        auth,
        limits,
    )
    .await
}

/// The authentication a unix socket serves under, refused if it would let
/// in callers the socket's permissions do not already limit.
async fn prepare_socket(
    catalog: &Arc<DatabaseCatalog>,
    auth: &AuthConfig,
    socket: &PgSocket,
) -> io::Result<AuthConfig> {
    use crate::auth::AuthMethod;

    let method = socket.method.unwrap_or(auth.method);

    if method == AuthMethod::Trust && socket.admits_others() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "refusing to serve the PostgreSQL protocol on {} with mode {:o} and trust \
                 authentication: every user on the machine would have unauthenticated access. \
                 Use a --socket-mode that admits only the owner and group, such as 660, or \
                 another --pg-socket-auth.",
                socket.path().display(),
                socket.mode
            ),
        ));
    }

    let socket_auth = AuthConfig {
        method,
        ..auth.clone()
    };

    // Peer needs the role catalogue even when the TCP side runs under trust
    // and so never made one.
    for database in catalog.all() {
        if let Err(e) = seed_roles(&database, &socket_auth).await {
            return Err(io::Error::new(io::ErrorKind::Other, e));
        }
    }

    Ok(socket_auth)
}

/// What a server listens on.
struct PgListeners {
    tcp: Option<TcpListener>,
    #[cfg(unix)]
    unix: Option<UnixSide>,
}

/// The unix socket, its file (removed when the server goes), and the
/// authentication its callers are held to.
#[cfg(unix)]
struct UnixSide {
    listener: tokio::net::UnixListener,
    file: rastcp::net::SocketFile,
    auth: AuthConfig,
}

/// A PostgreSQL client connection: TCP, or the unix socket.
enum PgSock {
    Tcp(TcpStream),
    #[cfg(unix)]
    Unix(tokio::net::UnixStream),
}

impl PgSock {
    fn is_unix(&self) -> bool {
        match self {
            PgSock::Tcp(_) => false,
            #[cfg(unix)]
            PgSock::Unix(_) => true,
        }
    }
}

impl AsyncRead for PgSock {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        match self.get_mut() {
            PgSock::Tcp(sock) => std::pin::Pin::new(sock).poll_read(cx, buf),
            #[cfg(unix)]
            PgSock::Unix(sock) => std::pin::Pin::new(sock).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for PgSock {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        match self.get_mut() {
            PgSock::Tcp(sock) => std::pin::Pin::new(sock).poll_write(cx, buf),
            #[cfg(unix)]
            PgSock::Unix(sock) => std::pin::Pin::new(sock).poll_write(cx, buf),
        }
    }

    fn poll_write_vectored(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> std::task::Poll<io::Result<usize>> {
        match self.get_mut() {
            PgSock::Tcp(sock) => std::pin::Pin::new(sock).poll_write_vectored(cx, bufs),
            #[cfg(unix)]
            PgSock::Unix(sock) => std::pin::Pin::new(sock).poll_write_vectored(cx, bufs),
        }
    }

    fn is_write_vectored(&self) -> bool {
        match self {
            PgSock::Tcp(sock) => sock.is_write_vectored(),
            #[cfg(unix)]
            PgSock::Unix(sock) => sock.is_write_vectored(),
        }
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        match self.get_mut() {
            PgSock::Tcp(sock) => std::pin::Pin::new(sock).poll_flush(cx),
            #[cfg(unix)]
            PgSock::Unix(sock) => std::pin::Pin::new(sock).poll_flush(cx),
        }
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        match self.get_mut() {
            PgSock::Tcp(sock) => std::pin::Pin::new(sock).poll_shutdown(cx),
            #[cfg(unix)]
            PgSock::Unix(sock) => std::pin::Pin::new(sock).poll_shutdown(cx),
        }
    }
}

/// A connection just accepted: the stream, who it is from (for logs), the
/// kernel-reported user of a unix caller, and which side it came in on.
struct Accepted {
    sock: PgSock,
    peer: String,
    peer_uid: Option<u32>,
    /// The client's address over TCP, for `pg_stat_activity`.
    peer_addr: Option<std::net::SocketAddr>,
}

/// The next connection on the TCP listener, or never if there is none.
async fn accept_tcp(listener: Option<&TcpListener>) -> io::Result<Accepted> {
    let Some(listener) = listener else {
        return std::future::pending().await;
    };
    let (stream, peer) = listener.accept().await?;
    Ok(Accepted {
        sock: PgSock::Tcp(stream),
        peer: peer.to_string(),
        peer_uid: None,
        peer_addr: Some(peer),
    })
}

#[cfg(unix)]
async fn accept_unix(side: Option<&UnixSide>) -> io::Result<Accepted> {
    let Some(side) = side else {
        return std::future::pending().await;
    };
    let (stream, _) = side.listener.accept().await?;
    // The caller's user, from the kernel: what peer authentication checks,
    // and what the logs name the connection by.
    let credentials = stream.peer_cred()?;
    let peer = match credentials.pid() {
        Some(pid) => format!("unix socket (uid {}, pid {})", credentials.uid(), pid),
        None => format!("unix socket (uid {})", credentials.uid()),
    };
    Ok(Accepted {
        sock: PgSock::Unix(stream),
        peer,
        peer_uid: Some(credentials.uid()),
        peer_addr: None,
    })
}

/// [`start_pgwire_with_limits`], serving a listener the caller already bound.
///
/// For a caller that must know the port before the server runs — a test
/// harness above all, which binds `127.0.0.1:0`. Handing over a port *number*
/// means letting go of the socket until the server binds it again, and in that
/// window a test running in parallel can be given the same freed port: one
/// test's client then reaches the other test's server and fails on whatever it
/// finds there ("table already exists"), a convincing engine error with nothing
/// wrong in the engine. Holding the socket throughout closes the window.
///
/// The listener is served as it is; connections that arrive before the accept
/// loop starts wait in its backlog.
pub async fn start_pgwire_on_listener(
    catalog: Arc<DatabaseCatalog>,
    listener: TcpListener,
    tls: TlsConfig,
    auth: AuthConfig,
    limits: ConnectionLimits,
) -> io::Result<()> {
    let limits = prepare_pgwire(&catalog, &auth, limits).await?;
    let listeners = PgListeners {
        tcp: Some(listener),
        #[cfg(unix)]
        unix: None,
    };
    serve_pgwire(catalog, listeners, tls, auth, limits).await
}

/// What has to hold before the first connection is accepted: valid limits,
/// fitted to the descriptor budget, and every database's roles.
async fn prepare_pgwire(
    catalog: &Arc<DatabaseCatalog>,
    auth: &AuthConfig,
    limits: ConnectionLimits,
) -> io::Result<ConnectionLimits> {
    limits.validate()?;
    // From here on `limits` is what is enforced and what `SHOW` reports.
    let limits = limits.fit_to_descriptor_limit();

    seed_catalogue_roles(catalog, auth).await?;
    Ok(limits)
}

/// Gives every database in `catalog` its role catalogue, with `auth`'s
/// bootstrap role in any that has none yet. A database that already has
/// roles is left as it is, so calling this again is harmless.
///
/// Every database needs its roles before the first connection tries to
/// authenticate: they are per database, so one seeded catalogue does not
/// make the others reachable. Public for `--protocol both`, which runs this
/// before the native listener seeds the same catalogue its own way.
pub async fn seed_catalogue_roles(
    catalog: &Arc<DatabaseCatalog>,
    auth: &AuthConfig,
) -> io::Result<()> {
    for database in catalog.all() {
        if let Err(e) = seed_roles(&database, auth).await {
            return Err(io::Error::new(io::ErrorKind::Other, e));
        }
    }
    Ok(())
}

/// The accept loop, shared by every way of starting the server.
async fn serve_pgwire(
    catalog: Arc<DatabaseCatalog>,
    listeners: PgListeners,
    tls: TlsConfig,
    auth: AuthConfig,
    limits: ConnectionLimits,
) -> io::Result<()> {
    if let Some(listener) = listeners.tcp.as_ref() {
        log::info!(
            "pgwire server listening on {} ({} authentication, TLS {})",
            listener.local_addr()?,
            auth.method.name(),
            match tls.mode {
                TlsMode::Disable => "disabled",
                TlsMode::Prefer => "optional",
                TlsMode::Require => "required",
            }
        );
    }
    #[cfg(unix)]
    if let Some(side) = listeners.unix.as_ref() {
        log::info!(
            "pgwire server listening on {} ({} authentication, no TLS)",
            side.file.path().display(),
            side.auth.method.name()
        );
    }

    let acceptor = match tls.mode {
        TlsMode::Disable => None,
        TlsMode::Prefer | TlsMode::Require => Some(build_tls_acceptor(&tls)?),
    };

    // Stop accepting on Ctrl+C/SIGTERM and let the sessions already running
    // finish, instead of having the process vanish mid-query.
    let (shutdown_tx, mut shutdown_rx) = tokio::sync::watch::channel(false);
    crate::shutdown::on_termination(move || {
        shutdown_tx.send_replace(true);
    });

    // Every session this server admits, so the shutdown can end the ones
    // still open after the drain grace (`end_remaining_sessions`).
    let sessions = SessionsEnd::register(&catalog);

    // Sessions admitted, against `max_connections`.
    let active = StdArc::new(AtomicUsize::new(0));
    // Connections over the cap that are still being told so. They need their
    // startup packet read before the refusal can be sent — over TLS, if that
    // is what they asked for — so they hold a socket for up to the handshake
    // timeout. Capped too, at the same number, so a storm costs at most twice
    // `max_connections` descriptors rather than whatever the storm sends.
    let rejecting = StdArc::new(AtomicUsize::new(0));

    let mut backoff = ACCEPT_BACKOFF_MIN;
    let mut failed_accepts: u64 = 0;
    let mut last_capacity_warning: Option<tokio::time::Instant> = None;

    loop {
        #[cfg(unix)]
        let accepted = tokio::select! {
            biased;

            _ = shutdown_rx.changed() => break,

            accepted = accept_tcp(listeners.tcp.as_ref()) => accepted,
            accepted = accept_unix(listeners.unix.as_ref()) => accepted,
        };
        #[cfg(not(unix))]
        let accepted = tokio::select! {
            biased;

            _ = shutdown_rx.changed() => break,

            accepted = accept_tcp(listeners.tcp.as_ref()) => accepted,
        };

        // An accept error is about this process or this one connection, never
        // about the listener, so it must not end the server. It used to: the
        // error was returned with `?`, the caller discarded it, and the process
        // exited — so the `EMFILE` a connection storm produces shut the
        // database down for everyone, including the sessions already running.
        let Accepted {
            sock: stream,
            peer,
            peer_uid,
            peer_addr,
        } = match accepted {
            Ok(accepted) => {
                if failed_accepts > 0 {
                    log::info!(
                        "pgwire accepting again after {} failed accept(s)",
                        failed_accepts
                    );
                }
                failed_accepts = 0;
                backoff = ACCEPT_BACKOFF_MIN;
                accepted
            }
            Err(e) if is_per_connection_accept_error(&e) => {
                // The peer gave up between SYN and accept. Nothing is short;
                // the next connection can be taken at once.
                log::debug!("pgwire accept: {}", e);
                continue;
            }
            Err(e) => {
                failed_accepts += 1;
                if failed_accepts == 1 {
                    log::warn!(
                        "pgwire accept failed: {}; retrying with backoff (up to {:?})",
                        e,
                        ACCEPT_BACKOFF_MAX
                    );
                } else {
                    log::debug!("pgwire accept failed again ({}): {}", failed_accepts, e);
                }
                tokio::select! {
                    biased;

                    _ = shutdown_rx.changed() => break,

                    _ = tokio::time::sleep(backoff) => {}
                }
                backoff = (backoff * 2).min(ACCEPT_BACKOFF_MAX);
                continue;
            }
        };

        // Admission is decided here, when the socket exists, as PostgreSQL's
        // postmaster decides it at fork. The slot is a guard so every way a
        // connection ends — a clean Terminate, an error, a timeout, a panic
        // unwinding the task — gives it back; a counter decremented at the end
        // of the task leaked a slot on every panic.
        let admission = match ConnectionSlot::try_acquire(&active, limits.max_connections) {
            Some(slot) => Admission::Admitted(slot),
            None => {
                let warn_due =
                    last_capacity_warning.is_none_or(|at| at.elapsed() >= ACCEPT_WARN_INTERVAL);
                if warn_due {
                    log::warn!(
                        "pgwire connection limit reached ({} sessions); refusing new \
                         connections with 53300",
                        limits.max_connections
                    );
                    last_capacity_warning = Some(tokio::time::Instant::now());
                }
                match ConnectionSlot::try_acquire(&rejecting, limits.max_connections) {
                    Some(slot) => Admission::TooMany(slot),
                    None => {
                        // Even the refusals are at their bound. Closing without
                        // a word is the only response left that costs nothing;
                        // the client sees the connection reset.
                        log::debug!(
                            "pgwire closing {} unanswered: {} refusals already in flight",
                            peer,
                            limits.max_connections
                        );
                        drop(stream);
                        continue;
                    }
                }
            }
        };

        // Disable Nagle's algorithm on the accepted connection. Linux does NOT
        // inherit TCP_NODELAY from the listener, so without this the server's
        // reply waits on the delayed-ACK timer whenever it leaves in more than
        // one segment — which the protocol's reply shape makes routine, since a
        // query answers with RowDescription, DataRows and CommandComplete
        // written separately.
        //
        // Measured on loopback before this line existed: `SELECT 1` — a
        // statement answered from a match arm, doing no work at all — took
        // **41 ms**, and every other statement paid the same floor on top of
        // whatever it actually cost. `psql` saw it too, so it was never a
        // client's fault. `rastcp` has had this since it hit the same wall;
        // pgwire was simply missed.
        // Without unix sockets (Windows) TCP is the only variant.
        #[allow(irrefutable_let_patterns)]
        if let PgSock::Tcp(stream) = &stream {
            let _ = stream.set_nodelay(true);

            // Without keepalive a peer that vanishes — a client host powered
            // off, a NAT entry expiring — leaves the socket established
            // forever, still holding a connection slot and, if it was inside
            // a block, an open transaction. Best-effort: a socket that refuses
            // it still works. A unix socket's peer is on this machine, and
            // its end is seen at once.
            if let Err(e) = enable_keepalive(stream) {
                log::debug!("pgwire could not enable TCP keepalive for {}: {}", peer, e);
            }
        }

        let catalog = catalog.clone();
        let tls_mode = tls.mode;
        let acceptor = acceptor.clone();
        // The socket's own authentication for a caller on it.
        #[cfg(unix)]
        let auth = match (&stream, listeners.unix.as_ref()) {
            (PgSock::Unix(_), Some(side)) => side.auth.clone(),
            _ => auth.clone(),
        };
        #[cfg(not(unix))]
        let auth = auth.clone();
        let registered = sessions.admit(&stream);
        let quiet = registered.as_ref().map(|r| r.quiet.clone());

        tokio::spawn(SESSION_QUIET.scope(quiet, async move {
            let context = ConnectionContext {
                too_many: matches!(admission, Admission::TooMany(_)),
                handshake_finished: StdArc::new(AtomicBool::new(false)),
                limits,
                peer_uid,
                peer_addr,
            };
            if let Err(e) =
                handle_connection(catalog, stream, acceptor, tls_mode, auth, &context).await
            {
                log::debug!("pgwire connection {} ended: {}", peer, e);
            }
            // Released here at the latest; on a panic, by the unwind.
            drop(admission);
            drop(registered);
        }));
    }

    drain_pgwire_connections(&active, &sessions).await;
    end_remaining_sessions(&active, &sessions).await;

    Ok(())
}

/// What a single-relation `SELECT`'s rows are, named and typed as they go
/// out: its select items when any fills a slot no fetched column occupies (a
/// constant, an expression, a row value, a window), its aggregate's items, or
/// else each column under its alias. `column_type` is what a plain column is
/// advertised as. One function for a table and a catalogue view, so the two
/// cannot describe the same select list differently.
fn select_list_fields(
    parsed: &crate::core::rql::lexer_query::QueryRows,
    table_fields: &[crate::core::row::schema::SchemaField],
    column_type: impl Fn(&crate::core::row::schema::SchemaField) -> DbType,
) -> Vec<(String, DbType)> {
    use crate::core::rql::aggregate::SelectItem;
    // The type a select item is *advertised* as.
    //
    // A shredded JSON column is stored as a `UUID` pointing at its
    // shadow table, and `reported_type` is what says `jsonb` instead —
    // its own doc comment requires every path that describes a column
    // to agree on that. The branches below used `result_type()`, which
    // for a plain column is the raw stored type, so a select mixing
    // such a column with a computed item, a window or an aggregate
    // advertised it as `uuid` and every typed client refused the row.
    // A plain `SELECT` of the same column was fine, which made it look
    // intermittent by query rather than by column.
    let advertised = |item: &SelectItem| -> DbType {
        match item {
            SelectItem::Column { field, .. } => column_type(field),
            other => other.reported_type(),
        }
    };
    // A select list containing a constant has no fetched column behind
    // that position, so the metadata comes from the list itself.
    if parsed.select_items.iter().any(|i| {
        matches!(
            i,
            SelectItem::Literal { .. }
                | SelectItem::Scalar { .. }
                // A row expression fills an output slot no fetched
                // column occupies, so the description has to come from
                // the select list or the row goes out with more fields
                // than were announced.
                | SelectItem::RowExpr { .. }
                // A window fills an output slot no fetched column
                // occupies, so its type must come from the select list.
                | SelectItem::Window { .. }
        )
    }) {
        return parsed.select_items.iter().map(|item| (item.label().to_string(), advertised(item))).collect();
    }
    // An aggregate result has no schema fields behind it: its columns
    // are the select items, named and typed by the plan.
    if let Some(plan) = &parsed.aggregate {
        return plan.items.iter().map(|item| (item.label().to_string(), advertised(item))).collect();
    }
    // Each column under its alias, as the rows go out.
    plain_select_fields(parsed, table_fields, column_type)
}

/// Gives a database the bootstrap role it needs to be reachable at all.
///
/// A no-op under `trust`, where no role is consulted, and a no-op on a database
/// whose catalogue already has rows — so this neither resurrects a deleted
/// account nor resets a password on restart.
/// The field a fetched column refers to.
///
/// `ColumnFetchingData::schema_id` is a `write_order`, **not** a position in
/// `fields`. The two agree only while the numbering has no gaps, and
/// `DROP COLUMN` opens one — a table with 22 fields can legitimately hold
/// `write_order` 22, which indexed the slice out of bounds and panicked the
/// worker, dropping the client's connection mid-statement.
/// The columns a select of plain columns goes out under, for Describe and
/// for the rows alike, so the two cannot disagree: each fetched column under
/// its select item's alias. The simple query path once used the field's own
/// name, so `SELECT id AS k` came back labelled `id` there and `k` under
/// Describe. `SELECT x AS v FROM t` was described
/// as `x`, so a driver reading `v` by name found nothing, and a derived table
/// that renamed a column described as having no columns at all. Matched by
/// the column, each item once, since the fetch need not be in select-list
/// order and one column may be selected twice under two names.
fn plain_select_fields(
    parsed: &crate::core::rql::lexer_query::QueryRows,
    table_fields: &[crate::core::row::schema::SchemaField],
    ty: impl Fn(&crate::core::row::schema::SchemaField) -> DbType,
) -> Vec<(String, DbType)> {
    let mut labels: Vec<Option<&str>> = parsed
        .select_items
        .iter()
        .map(|item| match item {
            crate::core::rql::aggregate::SelectItem::Column { label, .. } => Some(label.as_str()),
            _ => None,
        })
        .collect();
    let mut out = Vec::new();
    for c in parsed
        .requested_row_fetch
        .columns_fetching_data
        .iter()
        .take(parsed.visible_columns)
    {
        let Some(field) = field_of(table_fields, c.schema_id) else {
            continue;
        };
        let aliased = (0..parsed.select_items.len())
            .find(|&i| {
                labels[i].is_some()
                    && matches!(&parsed.select_items[i], crate::core::rql::aggregate::SelectItem::Column { field: f, .. }
                        if f.write_order == field.write_order)
            })
            .and_then(|i| labels[i].take());
        out.push((aliased.unwrap_or(&field.name).to_string(), ty(field)));
    }
    out
}

fn field_of<'a>(
    fields: &'a [crate::core::row::schema::SchemaField],
    schema_id: u64,
) -> Option<&'a crate::core::row::schema::SchemaField> {
    fields
        .iter()
        .find(|f| f.write_order == schema_id)
        .or_else(|| fields.get(schema_id as usize))
}

async fn seed_roles(database: &Arc<Database>, auth: &AuthConfig) -> Result<(), String> {
    if auth.method == crate::auth::AuthMethod::Trust {
        // No catalogue is made under trust, but the relations still get
        // their owner: a role created later is checked against them.
        crate::auth::prepare_owners(database, &auth.bootstrap_user).await;
        return Ok(());
    }
    crate::auth::ensure_role_catalogue(
        database,
        &auth.bootstrap_user,
        auth.bootstrap_password.as_deref(),
        auth.method,
    )
    .await
}

/// Waits out the sessions still running once the accept loop has stopped. The
/// grace period bounds it, so one long-running query cannot hold the process
/// open indefinitely.
async fn drain_pgwire_connections(active: &AtomicUsize, sessions: &SessionsEnd) {
    const DRAIN_GRACE: Duration = Duration::from_secs(10);
    const DRAIN_POLL: Duration = Duration::from_millis(50);

    let remaining = active.load(Ordering::Relaxed);

    if remaining == 0 {
        log::info!("pgwire server stopped, no active sessions");
        return;
    }

    log::info!("pgwire server stopping, draining {} session(s)", remaining);

    let deadline = tokio::time::Instant::now() + DRAIN_GRACE;

    loop {
        // Idle sessions outside a block have nothing to finish: ended at
        // once, and on every tick after, as busy ones become idle.
        sessions.end_quiet();
        let remaining = active.load(Ordering::Relaxed);

        if remaining == 0 {
            log::info!("All pgwire sessions drained");
            return;
        }

        if tokio::time::Instant::now() >= deadline {
            log::warn!(
                "Shutdown grace period elapsed with {} pgwire session(s) still active; closing anyway",
                remaining
            );
            return;
        }

        tokio::time::sleep(DRAIN_POLL).await;
    }
}

/// Each running server's sessions, so its shutdown can end the ones still
/// open after the drain grace (§3 Shutdown, RV17). Keyed by the server's
/// catalogue, so a test process running several servers ends only the
/// stopping one's.
///
/// Ending a session costs its statements nothing: the server shuts down the
/// read half of each session's socket (through a duplicate of its
/// descriptor, which keeps the socket alive until the session's entry is
/// gone, so a reused descriptor number is never touched), the session's next
/// read finds the end of the stream, and, seeing its server ending, it rolls
/// its block back and says 57P01 on the write half, which stays open. A
/// statement running when that happens finishes first. (Racing every idle
/// read against a signal cost ~0.7% of a prepared statement's instructions.)
struct SessionsEnd {
    key: usize,
    server: StdArc<ServerSessions>,
}

#[derive(Default)]
struct ServerSessions {
    ending: AtomicBool,
    /// Turned true with `ending`: what [`EndsWithServer`] waits on, so a
    /// session's read ends however the platform treats a socket whose read
    /// half was shut down.
    ended: tokio::sync::watch::Sender<bool>,
    next: std::sync::atomic::AtomicU64,
    /// Each admitted session's socket, and whether it is quiet: waiting for
    /// its next message outside a transaction block. See [`SessionsEnd::end_quiet`].
    open: parking_lot::Mutex<Vec<(u64, WatchSocket, StdArc<AtomicBool>)>>,
    /// The drain has begun: a quiet session whose read was ended is told
    /// 57P01, as one ended by `end_all` is.
    draining: AtomicBool,
}

tokio::task_local! {
    /// The running session's quiet flag (`ServerSessions::open`), set by its
    /// message loop around each wait for a message.
    static SESSION_QUIET: Option<StdArc<AtomicBool>>;
}

static SERVERS: parking_lot::Mutex<Vec<(usize, StdArc<ServerSessions>)>> = parking_lot::Mutex::new(Vec::new());

/// One admitted session's entry; removed (its duplicate descriptor closed)
/// when dropped.
struct SessionEntry {
    server: StdArc<ServerSessions>,
    id: u64,
    quiet: StdArc<AtomicBool>,
}

impl Drop for SessionEntry {
    fn drop(&mut self) {
        self.server.open.lock().retain(|(id, _, _)| *id != self.id);
    }
}

impl SessionsEnd {
    fn register(catalog: &Arc<DatabaseCatalog>) -> SessionsEnd {
        let key = Arc::as_ptr(catalog) as usize;
        let server = StdArc::new(ServerSessions::default());
        SERVERS.lock().push((key, server.clone()));
        SessionsEnd { key, server }
    }

    /// Records an admitted session's socket. `None` when its descriptor
    /// cannot be duplicated (the session then just runs to its end).
    fn admit(&self, stream: &PgSock) -> Option<SessionEntry> {
        let dup = watch_socket(stream).ok()?;
        let id = self.server.next.fetch_add(1, Ordering::Relaxed);
        let quiet = StdArc::new(AtomicBool::new(false));
        self.server.open.lock().push((id, dup, quiet.clone()));
        Some(SessionEntry {
            server: self.server.clone(),
            id,
            quiet,
        })
    }

    /// Ends, now, every session that is quiet: idle, outside a transaction
    /// block, so there is nothing to wait for. Called through the drain, so
    /// a session that finishes its block during the grace is ended then
    /// rather than at its end. Without this an idle pooled connection, which
    /// never ends by itself, held every stop for the whole 10 s grace —
    /// denevcloud's units took ~10 s to stop. PostgreSQL's fast shutdown
    /// ends idle sessions the same way; one running a statement or holding
    /// a block still gets the grace.
    ///
    /// A session that turns busy between the check and the shutdown of its
    /// read half runs that statement to its end and is ended at its next
    /// read, as `end_all` ends it.
    fn end_quiet(&self) {
        self.server.draining.store(true, Ordering::Release);
        for (_, socket, quiet) in self.server.open.lock().iter() {
            if quiet.load(Ordering::Acquire) {
                shutdown_read(socket);
            }
        }
    }

    /// Marks the server ending and shuts down the read half of every open
    /// session's socket.
    fn end_all(&self) {
        self.server.ending.store(true, Ordering::Release);
        self.server.ended.send_replace(true);
        for (_, socket, _) in self.server.open.lock().iter() {
            shutdown_read(socket);
        }
    }

    /// The sessions of the server serving `catalog`, for a session to learn
    /// when that server ends them; `None` when no server serves it.
    fn server_for(catalog: &Arc<DatabaseCatalog>) -> Option<StdArc<ServerSessions>> {
        let key = Arc::as_ptr(catalog) as usize;
        SERVERS.lock().iter().rev().find(|(k, _)| *k == key).map(|(_, s)| s.clone())
    }

    /// Whether the server serving `catalog` is ending its sessions: what a
    /// session asks when its read finds the end of the stream.
    fn ending_for(catalog: &Arc<DatabaseCatalog>) -> bool {
        let key = Arc::as_ptr(catalog) as usize;
        SERVERS
            .lock()
            .iter()
            .rev()
            .find(|(k, _)| *k == key)
            .is_some_and(|(_, s)| s.ending.load(Ordering::Acquire) || s.draining.load(Ordering::Acquire))
    }
}

impl Drop for SessionsEnd {
    fn drop(&mut self) {
        let mut all = SERVERS.lock();
        if let Some(i) = all.iter().rposition(|(k, s)| *k == self.key && StdArc::ptr_eq(s, &self.server)) {
            all.remove(i);
        }
    }
}

/// After the drain grace (docs/persistent-indexes.md §3 Shutdown, RV17):
/// the sessions still open are ended, each at its next idle read, with
/// 57P01 and its open block rolled back, releasing its tickets before
/// shutdown seals anything. A statement running is not interrupted: it
/// ends first (a commit path is never cut after its `commit()`), and the
/// wait for that is bounded too.
async fn end_remaining_sessions(active: &AtomicUsize, sessions: &SessionsEnd) {
    const END_GRACE: Duration = Duration::from_secs(5);
    if active.load(Ordering::Relaxed) == 0 {
        return;
    }
    log::info!(
        "Ending {} remaining pgwire session(s) before the shutdown seals",
        active.load(Ordering::Relaxed)
    );
    sessions.end_all();
    let deadline = tokio::time::Instant::now() + END_GRACE;
    while active.load(Ordering::Relaxed) > 0 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    if active.load(Ordering::Relaxed) > 0 {
        log::warn!(
            "{} pgwire session(s) were still running a statement when the shutdown seals began",
            active.load(Ordering::Relaxed)
        );
    }
}

/// Whether an `accept()` error concerns one connection rather than the
/// process, so the listener can carry straight on without pausing.
fn is_per_connection_accept_error(e: &io::Error) -> bool {
    matches!(
        e.kind(),
        io::ErrorKind::ConnectionAborted | io::ErrorKind::ConnectionReset
    )
}

/// One unit of a connection counter, given back when dropped.
struct ConnectionSlot(StdArc<AtomicUsize>);

impl ConnectionSlot {
    /// Takes a unit if the counter is below `cap`. A compare-and-swap rather
    /// than an increment followed by a check, so two connections arriving
    /// together cannot both see room for one.
    fn try_acquire(counter: &StdArc<AtomicUsize>, cap: usize) -> Option<Self> {
        counter
            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                (n < cap).then_some(n + 1)
            })
            .ok()
            .map(|_| Self(counter.clone()))
    }
}

impl Drop for ConnectionSlot {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Whether a connection was admitted as a session, or is over the cap and is
/// only being told so. Either way it holds a slot in its own counter.
enum Admission {
    Admitted(#[allow(dead_code)] ConnectionSlot),
    TooMany(#[allow(dead_code)] ConnectionSlot),
}

/// What the accept loop decided about a connection, carried into it.
struct ConnectionContext {
    /// Over `max_connections`: answer the startup packet with `53300`.
    too_many: bool,
    /// Set once the session is established, which disarms the handshake
    /// deadline on the stream.
    handshake_finished: StdArc<AtomicBool>,
    limits: ConnectionLimits,
    /// The operating-system user of a caller on the unix socket, as the
    /// kernel reports it. `None` over TCP. What peer authentication checks.
    peer_uid: Option<u32>,
    /// The client's address over TCP (`pg_stat_activity.client_addr`).
    peer_addr: Option<std::net::SocketAddr>,
}

/// A stream that fails with `TimedOut` once the handshake deadline passes,
/// until the handshake is marked finished.
///
/// The deadline is enforced on the socket rather than by dropping the
/// connection's future, because the handshake is not only waiting on the
/// client: authentication runs a catalogue query, and a statement future
/// dropped mid-flight can leave its autocommit transaction in progress for
/// good. Here only a wait on the client can time out; the engine's work is
/// never interrupted. Every read and write, the TLS handshake included, sits
/// under it, so a socket that sends nothing, half a startup packet, or a
/// startup packet and then no password is closed alike.
struct HandshakeDeadline<S> {
    inner: S,
    deadline: Pin<Box<tokio::time::Sleep>>,
    finished: StdArc<AtomicBool>,
}

impl<S> HandshakeDeadline<S> {
    fn new(inner: S, timeout: Duration, finished: StdArc<AtomicBool>) -> Self {
        Self {
            inner,
            deadline: Box::pin(tokio::time::sleep(timeout)),
            finished,
        }
    }

    /// Whether the deadline has passed with the handshake still unfinished.
    ///
    /// Polling the timer registers this task to be woken when it fires, which
    /// is what turns a read blocked forever into one that returns an error.
    fn expired(&mut self, cx: &mut Context<'_>) -> bool {
        !self.finished.load(Ordering::Acquire) && self.deadline.as_mut().poll(cx).is_ready()
    }
}

fn handshake_timed_out() -> io::Error {
    io::Error::new(
        io::ErrorKind::TimedOut,
        "connection did not complete its startup and authentication within the handshake timeout",
    )
}

impl<S: AsyncRead + Unpin> AsyncRead for HandshakeDeadline<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        match Pin::new(&mut this.inner).poll_read(cx, buf) {
            Poll::Pending if this.expired(cx) => Poll::Ready(Err(handshake_timed_out())),
            other => other,
        }
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for HandshakeDeadline<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        match Pin::new(&mut this.inner).poll_write(cx, buf) {
            Poll::Pending if this.expired(cx) => Poll::Ready(Err(handshake_timed_out())),
            other => other,
        }
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        match Pin::new(&mut this.inner).poll_write_vectored(cx, bufs) {
            Poll::Pending if this.expired(cx) => Poll::Ready(Err(handshake_timed_out())),
            other => other,
        }
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        match Pin::new(&mut this.inner).poll_flush(cx) {
            Poll::Pending if this.expired(cx) => Poll::Ready(Err(handshake_timed_out())),
            other => other,
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

/// How long an accepted socket may sit silent before the kernel starts
/// probing it, how far apart the probes are, and how many go unanswered
/// before the connection is declared dead: about two minutes from the last
/// traffic to a closed socket. The system defaults wait two hours before the
/// first probe, which is long enough for a dead peer's open transaction to
/// hold back reclamation through a whole working day of churn.
#[cfg(any(target_os = "linux", target_os = "android"))]
const KEEPALIVE_IDLE_SECS: libc::c_int = 60;
#[cfg(any(target_os = "linux", target_os = "android"))]
const KEEPALIVE_INTERVAL_SECS: libc::c_int = 15;
#[cfg(any(target_os = "linux", target_os = "android"))]
const KEEPALIVE_PROBES: libc::c_int = 4;

/// Turns on TCP keepalive for an accepted socket.
///
/// Through `libc` because tokio's `TcpStream` exposes no keepalive setter and
/// `socket2` is not a dependency of this crate.
#[cfg(unix)]
fn enable_keepalive(stream: &TcpStream) -> io::Result<()> {
    use std::os::fd::AsRawFd;

    fn set(
        fd: libc::c_int,
        level: libc::c_int,
        name: libc::c_int,
        value: libc::c_int,
    ) -> io::Result<()> {
        // SAFETY: `fd` is a live socket owned by the caller's `TcpStream` for
        // the duration of the call, and the option value is a `c_int` passed
        // with its exact size, which is what every option set here expects.
        let rc = unsafe {
            libc::setsockopt(
                fd,
                level,
                name,
                &value as *const libc::c_int as *const libc::c_void,
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            )
        };
        if rc == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }

    let fd = stream.as_raw_fd();
    set(fd, libc::SOL_SOCKET, libc::SO_KEEPALIVE, 1)?;
    // Elsewhere the timings stay at the system's defaults: the option names
    // differ per platform, and keepalive with slow timings still bounds a
    // dead peer where none bounded it at all.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        set(fd, libc::IPPROTO_TCP, libc::TCP_KEEPIDLE, KEEPALIVE_IDLE_SECS)?;
        set(fd, libc::IPPROTO_TCP, libc::TCP_KEEPINTVL, KEEPALIVE_INTERVAL_SECS)?;
        set(fd, libc::IPPROTO_TCP, libc::TCP_KEEPCNT, KEEPALIVE_PROBES)?;
    }
    Ok(())
}

#[cfg(not(unix))]
fn enable_keepalive(_stream: &TcpStream) -> io::Result<()> {
    Ok(())
}

/// How long a session that is ending waits to hand the client its last
/// bytes: the `FATAL` that says why, whatever output is still buffered, a TLS
/// `close_notify`.
///
/// None of it changes the outcome, because the session ends either way. A
/// client that has stopped reading — its receive window shut, the kernel's
/// send buffer full — would otherwise park that write for as long as it
/// keeps its socket open, and an idle timeout that ends a session only to
/// wait forever on its goodbye frees nothing: the connection slot, the
/// descriptor and the task all stay held. Keepalive does not catch it either:
/// a peer that is alive and simply not reading answers its probes.
const SESSION_END_WRITE_BOUND: Duration = Duration::from_secs(2);

/// Runs one of a session's final writes, giving up after `bound`.
async fn bounded_final_write<F>(bound: Duration, write: F) -> io::Result<()>
where
    F: Future<Output = io::Result<()>>,
{
    match tokio::time::timeout(bound, write).await {
        Ok(result) => result,
        Err(_) => Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "the client did not take the session's final bytes; closing without them",
        )),
    }
}

/// What `version()` answers, alone (`SELECT version()`, above the engine) or
/// inside an expression (`ScalarFunc::Version`): PostgreSQL's form, at the
/// `server_version` this server reports (16.3), with RasterizedDB named in
/// it. Drivers read the version out of it: Knex (Directus, Strapi) matched
/// `^PostgreSQL (.*?)( |$)` against `rasterizeddb (pgwire) …`, got nothing,
/// and crashed on connecting.
pub(crate) const SERVER_VERSION_TEXT: &str =
    concat!("PostgreSQL 16.3 (RasterizedDB ", env!("CARGO_PKG_VERSION"), ", pgwire), compiled by rustc, 64-bit");

const SSL_REQUEST_CODE: i32 = 80877103; // 0x04D2162F (1234, 5679)
const CANCEL_REQUEST_CODE: i32 = 80877102; // 0x04D2162E (1234, 5678)
const GSSENC_REQUEST_CODE: i32 = 80877104; // 0x04D21630 (1234, 5680)

tokio::task_local! {
    /// A second handle on this session's socket, for noticing that the client
    /// has gone while a statement is running.
    ///
    /// A task-local rather than a parameter: the whole session — startup, TLS,
    /// authentication, the message loop and every statement — runs in one task,
    /// and threading it through four signatures would touch the TLS and
    /// non-TLS startup paths for something only the statement path reads.
    static PEER_WATCH: Option<StdArc<PeerWatch>>;

    /// Where this session publishes the statement it is running, for a
    /// `CancelRequest` arriving on another connection to find. A task-local for
    /// the reason `PEER_WATCH` is one.
    static SESSION_CANCEL: StdArc<crate::core::cancel::SessionCancel>;
}

/// Runs `fut` with `cancel` as the session its statements publish themselves
/// in: what a cancelable native request (`\x01CANCELABLE:<token>;`) runs its
/// one statement under, so a `CANCEL` carrying the token finds it.
pub(crate) async fn with_session_cancel<F: std::future::Future>(
    cancel: StdArc<crate::core::cancel::SessionCancel>,
    fut: F,
) -> F::Output {
    SESSION_CANCEL.scope(cancel, fut).await
}

/// The session the running task's statement belongs to, if it runs in one.
pub(crate) fn current_session_cancel() -> Option<StdArc<crate::core::cancel::SessionCancel>> {
    SESSION_CANCEL.try_with(StdArc::clone).ok()
}

/// The end of an autocommit statement's reply, held until its table locks are
/// released (docs/persistent-indexes.md §7, "As built (B3b)").
///
/// An autocommit statement's owner O holds its ACCESS SHARE and ROW EXCLUSIVE
/// locks to its end: after the commit, the outcome flush and the sync, after
/// its CTE temporaries are dropped, when its scope in [`execute_recorded`]
/// ends. The reply used to be written inside that scope, and an
/// `ErrorResponse` is flushed at once (as is a result that passes
/// `wire_out::FLUSH_AT`), so a client could read its statement's answer and
/// start the next thing it does, on this connection or another, while the
/// statement's locks were still held: a `LOCK TABLE … NOWAIT` refused, a DDL
/// queued, by a statement the client had already seen finish.
///
/// So from the first message that ends the statement's reply
/// (`CommandComplete`, `ErrorResponse`, `EmptyQueryResponse`,
/// `PortalSuspended`), everything [`send_message`] would write is kept here
/// instead, and written after the scope has released O: release after
/// durability, before the reply. Rows ahead of it still stream as they
/// always did (the result is not buffered whole); only its last few
/// messages wait. A block's statements are not held: the block's owner keeps
/// its locks to COMMIT or ROLLBACK, which release before they reply.
///
/// The bytes live on the statement's cancel signal (`HeldReply`), which is
/// scoped to exactly the statement and outside its owner's scope.
type ReplyHold = crate::core::cancel::HeldReply;

tokio::task_local! {
    /// Set while a statement runs for another one, its reply going to a
    /// buffer rather than the client (see [`hold_reply`]).
    static INTERNAL_RUN: ();
}

tokio::task_local! {
    /// Set for the life of a session another protocol's front end opened
    /// over the in-process pipe (`proxied::serve_proxied`): the one kind of
    /// session that accepts [`SYSTEM_STATEMENT_TAG`]. A client of the
    /// PostgreSQL listener can write any message type, so the announcement
    /// means nothing on its connection.
    pub(super) static PROXIED_SESSION: ();
}

/// A frontend message no PostgreSQL client sends: from a front end over its
/// in-process pipe, it says the `Query` that follows is the front end's own
/// statement on its catalogue (`__rdb_routines`, `__rdb_mysql_on_update`),
/// which the catalogue guard then lets through. Its body is empty.
pub(crate) const SYSTEM_STATEMENT_TAG: u8 = b'!';

tokio::task_local! {
    /// The SELECT whose `RowDescription` is being sent, and its database:
    /// where [`send_row_description`] reads each column's table, number,
    /// type and modifier (`catalog_model::column_origins`). Every column was
    /// "no table, no column", and `varchar(20)` was `text` with no length,
    /// so a driver could not say which table a column came from, whether it
    /// was a key or nullable, or how long it could be.
    static DESCRIBED: (Arc<Database>, StdArc<str>);
}

/// Runs `fut` with `sql` as the statement [`send_row_description`] reads
/// column origins from, when it is a SELECT or a write with `RETURNING`.
async fn describing<F: std::future::Future>(database: &Arc<Database>, sql: &str, fut: F) -> F::Output {
    let word = sql.trim_start().get(..6);
    let write = word.is_some_and(|w| {
        w.eq_ignore_ascii_case("INSERT") || w.eq_ignore_ascii_case("UPDATE") || w.eq_ignore_ascii_case("DELETE")
    });
    if word.is_some_and(|w| w.eq_ignore_ascii_case("SELECT"))
        || (write && crate::core::rql::join::find_keyword(sql, "RETURNING", 0).is_some())
    {
        DESCRIBED.scope((database.clone(), StdArc::from(sql)), fut).await
    } else {
        fut.await
    }
}

/// The catalogue guard (`privileges::catalog_refusal`) for a statement of
/// this session: `None` for the engine's own sessions and a front end's
/// announced catalogue statements, which alone may reach the catalogues.
fn catalogue_guard(state: &SessionState, stmt: &str) -> Option<(&'static str, String)> {
    if state.system_catalog || state.system_statement {
        return None;
    }
    #[cfg(feature = "broker")]
    if !state.principal.superuser
        && crate::core::broker::ddl_policy() == crate::core::broker::DdlPolicy::Superuser
        && crate::core::broker::sql::is_broker_ddl(stmt)
    {
        return Some(("42501", "creating and removing broker objects needs a superuser here".to_string()));
    }
    crate::core::rql::privileges::catalog_refusal(stmt)
}

/// Runs `fut`, a statement run for another, outside the reply hold.
pub(super) async fn internal_run<F: std::future::Future>(fut: F) -> F::Output {
    INTERNAL_RUN.scope((), fut).await
}

/// Whether `tag` ends a statement's reply (see [`ReplyHold`]).
fn ends_reply(tag: u8) -> bool {
    matches!(tag, b'C' | b'E' | b'I' | b's')
}

/// Keeps a message for the statement's [`ReplyHold`] when one is open and
/// holding (or `tag` begins holding); `false` when it should be written now.
fn hold_reply(tag: u8, header: &[u8], payload: &[u8]) -> bool {
    // A statement run for another (`run_internal`) writes its whole reply
    // to the buffer it was given: its `CommandComplete` is not the end of
    // the client's reply, and held, it started holding everything after it,
    // which then reached the client behind the real reply.
    if INTERNAL_RUN.try_with(|_| ()).is_ok() {
        return false;
    }
    crate::core::cancel::STATEMENT_CANCEL
        .try_with(|cancel| {
            let Some(hold) = cancel.held_reply() else {
                return false;
            };
            let mut hold: parking_lot::MutexGuard<'_, ReplyHold> = hold.lock();
            if !hold.holding && !ends_reply(tag) {
                return false;
            }
            hold.holding = true;
            hold.error |= tag == b'E';
            hold.bytes.extend_from_slice(header);
            hold.bytes.extend_from_slice(payload);
            true
        })
        .unwrap_or(false)
}

/// Test hook: a statement carrying the comment `/* rdb_release_delay_ms=N */`
/// waits N ms between its end and its owner's release, so a test can tell a
/// reply sent before the release from one sent after it. Per statement, so
/// no other test's statements are slowed. Off in every server build.
#[cfg(any(test, feature = "test_tokens"))]
fn test_release_delay(stmt: &str) -> Option<std::time::Duration> {
    let at = stmt.find("/* rdb_release_delay_ms=")? + "/* rdb_release_delay_ms=".len();
    let digits: String = stmt[at..].chars().take_while(|c| c.is_ascii_digit()).collect();
    digits.parse().ok().map(std::time::Duration::from_millis)
}

/// The duplicate descriptor `PEER_WATCH` holds, and what the session's read
/// buffer knows that the descriptor cannot see.
///
/// The session reads through [`wire_out::WireStream`], which takes whatever the
/// kernel has in one read. Messages a client pipelined behind the statement
/// running now therefore sit in that buffer rather than in the kernel, where
/// `peek` would have found them — so a client that sent `Query` then
/// `Terminate` and closed would look gone where it used to look present.
/// `input_buffered` restores the old answer: bytes still unread anywhere mean
/// the client is not known to have gone.
pub(crate) struct PeerWatch {
    socket: WatchSocket,
    input_buffered: std::sync::atomic::AtomicBool,
}

impl PeerWatch {
    fn new(socket: WatchSocket) -> Self {
        Self {
            socket,
            input_buffered: std::sync::atomic::AtomicBool::new(false),
        }
    }

    /// Records whether unread client bytes are held in the session's buffer.
    pub(crate) fn set_input_buffered(&self, buffered: bool) {
        self.input_buffered.store(buffered, Ordering::Relaxed);
    }

    /// `client_has_gone`, answered as if the read buffer were still in the
    /// kernel.
    fn gone(&self) -> bool {
        !self.input_buffered.load(Ordering::Relaxed) && client_has_gone(&self.socket)
    }
}

/// A duplicate of a client's descriptor, kept to look at the connection from
/// outside the session: whether the client has gone, and to end the session
/// at shutdown. The same descriptor for TCP and a unix socket; peeking and
/// shutting down work the same on both.
#[cfg(unix)]
type WatchSocket = std::os::fd::OwnedFd;
#[cfg(not(unix))]
type WatchSocket = std::net::TcpStream;

/// A duplicate of `stream`'s descriptor. It sees the same connection: a peek
/// on it reports end-of-file when the peer goes, whether or not the session is
/// inside TLS, because it is watching the socket underneath.
#[cfg(unix)]
fn watch_socket(stream: &PgSock) -> io::Result<WatchSocket> {
    use std::os::fd::AsFd;
    match stream {
        PgSock::Tcp(sock) => sock.as_fd().try_clone_to_owned(),
        PgSock::Unix(sock) => sock.as_fd().try_clone_to_owned(),
    }
}

#[cfg(not(unix))]
fn watch_socket(stream: &PgSock) -> io::Result<WatchSocket> {
    use std::os::windows::io::AsSocket;
    match stream {
        PgSock::Tcp(sock) => {
            let copy = std::net::TcpStream::from(sock.as_socket().try_clone_to_owned()?);
            copy.set_nonblocking(true)?;
            Ok(copy)
        }
    }
}

/// A session's stream whose reads end, as at the end of the stream, once its
/// server ends its sessions ([`SessionsEnd::end_all`]); writes pass through,
/// so the session can still tell the client why.
///
/// `shutdown_read` alone did this on Unix, where a read on a socket whose
/// read half was shut down sees end-of-file. A pending read on Windows never
/// does: an idle session, or one reading ahead after an `Execute`, outlived
/// the shutdown there, and its client never got its 57P01. Every read site
/// of the session goes through this, so each ends the same way.
struct EndsWithServer<'a, S> {
    inner: &'a mut S,
    /// The server's sessions, and a wait on their end, polled only when a
    /// read is about to wait: a read with bytes to hand pays one load.
    server: Option<(StdArc<ServerSessions>, std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>)>,
}

impl<'a, S> EndsWithServer<'a, S> {
    fn new(inner: &'a mut S, server: Option<StdArc<ServerSessions>>) -> Self {
        let server = server.map(|server| {
            let mut rx = server.ended.subscribe();
            let ended = Box::pin(async move {
                let _ = rx.wait_for(|ended| *ended).await;
            }) as std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>;
            (server, ended)
        });
        EndsWithServer { inner, server }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for EndsWithServer<'_, S> {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        let this = &mut *self;
        // Nothing filled is the end of the stream.
        if let Some((server, _)) = &this.server
            && server.ending.load(Ordering::Acquire)
        {
            return std::task::Poll::Ready(Ok(()));
        }
        match std::pin::Pin::new(&mut *this.inner).poll_read(cx, buf) {
            std::task::Poll::Pending => {
                // Woken by the end as well as by bytes.
                let over = this.server.as_mut().is_some_and(|(_, ended)| ended.as_mut().poll(cx).is_ready());
                if over { std::task::Poll::Ready(Ok(())) } else { std::task::Poll::Pending }
            }
            ready => ready,
        }
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for EndsWithServer<'_, S> {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        std::pin::Pin::new(&mut *self.inner).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> std::task::Poll<io::Result<usize>> {
        std::pin::Pin::new(&mut *self.inner).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut *self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut *self.inner).poll_shutdown(cx)
    }
}

/// Ends the read half of a watched session's socket, which its next read sees
/// as the end of the stream.
fn shutdown_read(socket: &WatchSocket) {
    #[cfg(unix)]
    {
        use std::os::fd::AsRawFd;
        // SAFETY: a live descriptor owned by `socket` for the call.
        unsafe {
            libc::shutdown(socket.as_raw_fd(), libc::SHUT_RD);
        }
    }
    #[cfg(not(unix))]
    {
        let _ = socket.shutdown(std::net::Shutdown::Read);
    }
}

/// Watching is best-effort. If the descriptor cannot be duplicated the session
/// runs exactly as it did before, with `statement_timeout` as its only bound.
fn duplicate_for_watch(stream: &PgSock) -> Option<StdArc<PeerWatch>> {
    watch_socket(stream).map(|copy| StdArc::new(PeerWatch::new(copy))).ok()
}

/// Whether the client on `socket` has gone, without blocking and without
/// consuming anything.
///
/// `MSG_PEEK` leaves the bytes where they are, which it must: the extended
/// protocol pipelines Parse/Bind/Describe/Execute/Sync, and a check that
/// consumed them would steal protocol messages from the session.
#[cfg(unix)]
fn client_has_gone(socket: &WatchSocket) -> bool {
    use std::os::fd::AsRawFd;
    let mut byte = [0u8; 1];
    // SAFETY: a one-byte buffer owned here, and a descriptor `socket` keeps
    // open for the call. MSG_DONTWAIT: this is asked from inside a scan, and
    // must answer at once.
    let peeked = unsafe {
        libc::recv(
            socket.as_raw_fd(),
            byte.as_mut_ptr().cast(),
            1,
            libc::MSG_PEEK | libc::MSG_DONTWAIT,
        )
    };
    let result = if peeked < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(peeked as usize)
    };
    match result {
        // Readable and empty is end-of-file: the peer has closed.
        Ok(0) => true,
        // Bytes waiting, so the client is still there.
        Ok(_) => false,
        Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => false,
        Err(ref e) if e.kind() == io::ErrorKind::Interrupted => false,
        // A reset — which is what an abandoned client with unread data sends —
        // or any other error: this socket will not come back.
        Err(_) => true,
    }
}

#[cfg(not(unix))]
fn client_has_gone(socket: &WatchSocket) -> bool {
    let mut byte = [0u8; 1];
    match socket.peek(&mut byte) {
        // Readable and empty is end-of-file: the peer sent FIN.
        Ok(0) => true,
        // Bytes waiting, so the client is still there.
        Ok(_) => false,
        Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => false,
        // A reset — which is what an abandoned client with unread data sends —
        // or any other error: this socket will not come back.
        Err(_) => true,
    }
}

async fn handle_connection(
    catalog: Arc<DatabaseCatalog>,
    tcp: PgSock,
    acceptor: Option<TlsAcceptor>,
    tls_mode: TlsMode,
    auth: AuthConfig,
    context: &ConnectionContext,
) -> io::Result<()> {
    let watch = duplicate_for_watch(&tcp);
    // No TLS on a unix socket, whatever `--pg-tls` says: see `PgSocket`.
    let tls_mode = if tcp.is_unix() { TlsMode::Disable } else { tls_mode };
    // The deadline sits underneath everything, TLS included, and is disarmed
    // once the session is established (`finish_startup`).
    let tcp = HandshakeDeadline::new(
        tcp,
        context.limits.handshake_timeout,
        context.handshake_finished.clone(),
    );
    PEER_WATCH
        .scope(
            watch,
            handle_connection_inner(catalog, tcp, acceptor, tls_mode, auth, context),
        )
        .await
}

async fn handle_connection_inner(
    catalog: Arc<DatabaseCatalog>,
    mut tcp: HandshakeDeadline<PgSock>,
    acceptor: Option<TlsAcceptor>,
    tls_mode: TlsMode,
    auth: AuthConfig,
    context: &ConnectionContext,
) -> io::Result<()> {
    // PostgreSQL clients may send one or more 8-byte startup *requests* before the
    // real StartupMessage (e.g., GSSENCRequest, SSLRequest). If we don't answer
    // them correctly, many clients will hang during connect and pools will time out.
    loop {
        let (first_len, first_buf) = read_startup_packet_or_refuse(&mut tcp).await?;
        let first_code = i32::from_be_bytes(first_buf[0..4].try_into().unwrap());

        // CancelRequest: length 16, the code, then the process id and secret
        // key a session was given in BackendKeyData. Answered with nothing —
        // PostgreSQL never says whether a cancel matched anything — and the
        // connection, which exists only to carry it, is closed.
        if first_len == 16 && first_code == CANCEL_REQUEST_CODE {
            let pid = i32::from_be_bytes(first_buf[4..8].try_into().unwrap());
            let key = i32::from_be_bytes(first_buf[8..12].try_into().unwrap());
            let stopped = crate::core::cancel::cancel_request(pid, key);
            log::debug!("pgwire CancelRequest for session {}: {}", pid, stopped);
            return Ok(());
        }

        if first_len == 8 {
            match first_code {
                SSL_REQUEST_CODE => {
                    match tls_mode {
                        TlsMode::Disable => {
                            // Deny SSL.
                            tcp.write_all(b"N").await?;
                            tcp.flush().await?;
                            // Client will follow up with a cleartext StartupMessage.
                            continue;
                        }
                        TlsMode::Prefer | TlsMode::Require => {
                            tcp.write_all(b"S").await?;
                            tcp.flush().await?;
                            let acceptor = acceptor.ok_or_else(|| {
                                io::Error::new(io::ErrorKind::Other, "TLS acceptor not configured")
                            })?;
                            let mut tls_stream = acceptor.accept(tcp).await.map_err(|e| {
                                io::Error::new(io::ErrorKind::ConnectionAborted, e.to_string())
                            })?;
                            // After TLS handshake, client sends a fresh StartupMessage.
                            // The client's certificate, if it sent one the CA
                            // signed, for `cert` authentication.
                            let cert = tls_stream
                                .get_ref()
                                .1
                                .peer_certificates()
                                .and_then(|c| c.first())
                                .map(|c| c.as_ref().to_vec());
                            let result = client_cert::scoped(
                                cert,
                                run_session_after_ssl(catalog, &mut tls_stream, &auth, context),
                            )
                            .await;

                            // Close the TLS session before dropping it. Dropping
                            // the stream closes the socket without sending
                            // `close_notify`, which is an unclean shutdown: the
                            // peer cannot tell a finished session from a
                            // truncated one, and sqlx logs a warning every time
                            // it returns a connection to the pool. Best-effort —
                            // the session is over either way, and a client that
                            // has already gone will fail this write. Bounded,
                            // because one that has stopped reading never would.
                            let shutdown = bounded_final_write(
                                SESSION_END_WRITE_BOUND,
                                tls_stream.shutdown(),
                            )
                            .await;
                            if let Err(e) = shutdown {
                                log::debug!("TLS shutdown: {}", e);
                            }
                            return result;
                        }
                    }
                }
                GSSENC_REQUEST_CODE => {
                    // We don't support GSS-encrypted connections; explicitly deny.
                    tcp.write_all(b"N").await?;
                    tcp.flush().await?;
                    continue;
                }
                CANCEL_REQUEST_CODE => {
                    // Best-effort: we don't support cancel, so just close.
                    log::debug!("pgwire received CancelRequest; closing");
                    return Ok(());
                }
                other => {
                    // Unknown 8-byte request (e.g., future extensions). Deny in a
                    // libpq-compatible way: most of these expect a single-byte response.
                    log::debug!(
                        "pgwire received unknown 8-byte startup request code {}; denying",
                        other
                    );
                    tcp.write_all(b"N").await?;
                    tcp.flush().await?;
                    continue;
                }
            }
        }

        // Not an 8-byte request: this should be a cleartext StartupMessage.
        if matches!(tls_mode, TlsMode::Require) {
            // Respond in cleartext (since the client spoke cleartext) and close.
            send_fatal_error_response(
                &mut tcp,
                "08004",
                "TLS is required (send SSLRequest / use sslmode=require)",
            )
            .await?;
            return Ok(());
        }

        // The StartupMessage was already read; its parameters carry the user
        // name, so they are parsed rather than discarded.
        let _ = first_len;
        let parameters = parse_startup_parameters(&first_buf);
        return finish_startup(catalog, &mut tcp, &parameters, &auth, context).await;
    }
}

async fn run_session_after_ssl<S>(
    catalog: Arc<DatabaseCatalog>,
    stream: &mut S,
    auth: &AuthConfig,
    context: &ConnectionContext,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // After SSL negotiation (either accepted or denied), the client sends StartupMessage.
    let (_, payload) = read_startup_packet_or_refuse(stream).await?;
    let parameters = parse_startup_parameters(&payload);
    finish_startup(catalog, stream, &parameters, auth, context).await
}

/// Authenticates, then reports the session parameters and enters the loop.
///
/// A failure is sent as a fatal error rather than a dropped connection, so the
/// client reports why it was refused instead of a broken pipe.
async fn finish_startup<S>(
    catalog: Arc<DatabaseCatalog>,
    stream: &mut S,
    parameters: &HashMap<String, String>,
    auth: &AuthConfig,
    context: &ConnectionContext,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // Over the cap. Refused only now, after the startup packet and any TLS
    // negotiation, because that is where a client is able to read an error:
    // one written in reply to an `SSLRequest` would be taken for the server's
    // answer to it. PostgreSQL refuses at the same point, with the same code.
    if context.too_many {
        log::debug!(
            "connection refused: max_connections ({}) reached",
            context.limits.max_connections
        );
        send_fatal_error_response(stream, "53300", "sorry, too many clients already").await?;
        return Ok(());
    }

    // The database is resolved before the password is checked, because roles
    // are per database: which catalogue answers for this user depends on which
    // database was asked for. A name that does not exist is therefore reported
    // to a client that has not authenticated yet — see
    // [`crate::core::database::catalog`] for why that trade is the right way
    // round.
    //
    // libpq always sends a name; a client that sends none gets the default
    // rather than a refusal.
    let requested = parameters
        .get("database")
        .map(String::as_str)
        .unwrap_or_else(|| catalog.default_name())
        .to_string();

    // Refused with a reason. Before this the exclusion was an accident — a
    // database being imported had no role catalogue yet, so every login failed
    // as "password authentication failed", which says nothing about why.
    if catalog.is_loading(&requested) {
        log::info!("connection refused: {:?} is being imported", requested);
        send_fatal_error_response(
            stream,
            "57P03",
            &format!(
                "database \"{}\" is being imported and is not ready for connections yet; \
                 it will accept them once the import finishes",
                requested
            ),
        )
        .await?;
        return Ok(());
    }

    let Some(session) = catalog.connect(&requested) else {
        log::info!("connection refused: no database named {:?}", requested);
        send_fatal_error_response(
            stream,
            "3D000",
            &format!("database \"{}\" does not exist", requested),
        )
        .await?;
        return Ok(());
    };
    // `session` is held for the life of this connection: `DROP DATABASE` counts
    // what is still attached before it removes anything.
    let database = session.database().clone();

    // From here on the session reads and writes through one buffer each way;
    // see `wire_out` for when output is sent. Nothing reads `stream` directly
    // after this, which is what lets the read buffer run ahead safely.
    let watch = PEER_WATCH.try_with(|w| w.clone()).ok().flatten();
    let mut conn = wire_out::WireStream::new(stream, watch);
    let result =
        authenticate_and_serve(catalog, &database, &mut conn, parameters, auth, context).await;
    // Whatever is still buffered was owed to the client. Best-effort: on an
    // error path the socket may already be gone, and bounded, because a
    // client that stopped reading would otherwise hold the session open here
    // after it has ended.
    let _ = bounded_final_write(SESSION_END_WRITE_BOUND, conn.flush()).await;
    result
}

async fn authenticate_and_serve<S>(
    catalog: Arc<DatabaseCatalog>,
    database: &Arc<Database>,
    stream: &mut S,
    parameters: &HashMap<String, String>,
    auth: &AuthConfig,
    context: &ConnectionContext,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let principal = match authenticate(database, stream, parameters, auth, context.peer_uid).await {
        Ok(principal) => {
            log::debug!(
                "authenticated {} via {}{}{}",
                principal.name,
                auth.method.name(),
                if principal.authenticated { "" } else { " (no credential proven)" },
                if principal.superuser { ", superuser" } else { "" }
            );
            principal
        }
        // Out of time is not a wrong password, and saying `28P01` would send
        // whoever reads the log looking for a credential problem. PostgreSQL's
        // words and code for it. Best-effort: the client that let the
        // deadline pass may not be reading, and the deadline still bounds
        // this write.
        Err(e) if e.kind() == io::ErrorKind::TimedOut => {
            log::info!("authentication timed out");
            let _ = send_fatal_error_response(
                stream,
                "57014",
                "canceling authentication due to timeout",
            )
            .await;
            return Ok(());
        }
        Err(e) => {
            log::info!("authentication refused: {}", e);
            // A `trust` login of a role that cannot log in (no such role,
            // NOLOGIN) is no wrong password: PostgreSQL's 28000.
            let code = if e.kind() == io::ErrorKind::NotFound { "28000" } else { "28P01" };
            send_fatal_error_response(stream, code, &e.to_string()).await?;
            return Ok(());
        }
    };

    // Its role's VALID UNTIL and CONNECTION LIMIT (R2), the slot held for
    // the session's life.
    let _role_slot = match crate::auth::admit_role_login(
        database,
        &principal.name,
        principal.superuser,
        principal.authenticated && !matches!(auth.method, crate::auth::AuthMethod::Peer),
    )
    .await
    {
        Ok(slot) => slot,
        Err((code, message)) => {
            log::info!("login refused for {}: {message}", principal.name);
            send_fatal_error_response(stream, code, &message).await?;
            return Ok(());
        }
    };
    // A licensed tenancy policy admits the session and bounds its database
    // (T7: connections counted only after authentication, a statement
    // timeout the client cannot start above). Open by default.
    let tenant_timeout = {
        let ctx = crate::core::policy_hooks::SessionContext {
            role: &principal.name,
            database: &database.name,
            protocol: "pgwire",
            superuser: principal.superuser,
        };
        let policy = crate::core::policy_hooks::tenancy();
        if let Err(e) = policy.admit(&ctx) {
            send_fatal_error_response(stream, "28000", e.trim_start_matches("28000: ")).await?;
            return Ok(());
        }
        // The leader, or a follower serving linearizable reads (B4.1).
        #[cfg(feature = "sharding_raft")]
        if let Err(e) = crate::core::shard::raft_apply::admits_session() {
            send_fatal_error_response(stream, "57P03", e.trim_start_matches("57P03: ")).await?;
            return Ok(());
        }
        let limits = policy.limits(&database.name);
        if let Some(max) = limits.max_connections {
            let sessions = catalog.listing().iter().find(|e| e.name == database.name).map_or(0, |e| e.sessions);
            if sessions > max as u64 {
                send_fatal_error_response(
                    stream,
                    "53300",
                    &format!("too many connections for database \"{}\" (its limit is {max})", database.name),
                )
                .await?;
                return Ok(());
            }
        }
        limits.statement_timeout_ms
    };

    // The role's ALTER ROLE … SET values, under the client's own (R2).
    let parameters = with_role_settings(database, &principal.name, parameters).await;
    let parameters = parameters.as_ref();
    // This session's cancel target: a process id unique among live sessions
    // and a secret key from the cryptographic generator, removed from the
    // registry when the session ends (the guard is dropped).
    let mut key = [0u8; 4];
    crate::auth::fill_random(&mut key);
    let registration = crate::core::cancel::register_session(key);
    {
        let mut a = registration.session.activity.lock().unwrap_or_else(|e| e.into_inner());
        a.user = principal.name.clone();
        a.database = database.name.clone();
        a.application_name = parameters.get("application_name").cloned().unwrap_or_default();
        a.client_addr = context.peer_addr.map(|p| p.ip());
        a.client_port = context.peer_addr.map(|p| p.port());
        a.state = "idle";
    }
    send_startup_responses(stream, registration.pid, registration.key).await?;
    // The session is established; from here a quiet client is an idle
    // session, bounded (if at all) by the idle timeouts instead.
    context.handshake_finished.store(true, Ordering::Release);
    let startup_timeout = (
        match (startup_statement_timeout(parameters), tenant_timeout) {
            (Some(asked), Some(cap)) if asked > 0 => Some(asked.min(cap)),
            (_, Some(cap)) => Some(cap),
            (asked, None) => asked.or_else(default_statement_timeout),
        },
        startup_lock_timeout(parameters),
        startup_shape_change(parameters),
        startup_statement_memory(parameters),
    );
    let viewer = crate::core::cancel::Viewer { user: principal.name.clone(), superuser: principal.superuser };
    crate::core::cancel::VIEWER.scope(viewer, SESSION_CANCEL
        .scope(
            registration.session.clone(),
            run_message_loop(
                catalog,
                database,
                auth.clone(),
                principal,
                context.limits,
                stream,
                startup_timeout,
                registration.pid,
            ),
        ))
        .await
}

#[cfg(test)]
mod peer_watch_tests {
    use super::client_has_gone;

    /// The assumption the whole disconnect check rests on: a duplicate of the
    /// accepted socket reports the peer's departure.
    #[test]
    fn a_duplicate_descriptor_sees_the_client_go() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let address = listener.local_addr().expect("addr");
        let client = std::net::TcpStream::connect(address).expect("connect");
        let (accepted, _) = listener.accept().expect("accept");

        let watch = accepted.try_clone().expect("dup");
        watch.set_nonblocking(true).expect("nonblocking");
        #[cfg(unix)]
        let watch = std::os::fd::OwnedFd::from(watch);

        assert!(!client_has_gone(&watch), "the client is still connected");

        drop(client);
        // The close travels through the loopback; give it a moment.
        for _ in 0..200 {
            if client_has_gone(&watch) {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        panic!("a departed client was never noticed on the duplicate descriptor");
    }

    /// The same on a unix socket, where the check is how a statement learns
    /// that the client on the PostgreSQL socket has gone.
    #[cfg(unix)]
    #[test]
    fn a_duplicate_descriptor_sees_a_unix_client_go() {
        let (client, accepted) = std::os::unix::net::UnixStream::pair().expect("a pair");
        let watch = std::os::fd::OwnedFd::from(accepted.try_clone().expect("dup"));

        assert!(!client_has_gone(&watch), "the client is still connected");

        // Bytes waiting are a client that is there, not one that has gone.
        use std::io::Write;
        (&client).write_all(b"Q").expect("write");
        assert!(!client_has_gone(&watch), "a client with a message waiting was taken for gone");

        drop(client);
        // The bytes left unread still say nothing about the client; once
        // they are read, what is left is the end of the stream.
        let mut byte = [0u8; 1];
        use std::io::Read;
        (&accepted).read_exact(&mut byte).expect("the waiting byte");
        assert!(client_has_gone(&watch), "a departed unix client was not noticed");
    }
}

/// `statement_timeout` as the StartupMessage asked for it.
///
/// Drivers set this at connection time rather than with a `SET` roundtrip —
/// sea-orm's `ConnectOptions::statement_timeout` becomes libpq's
/// `options=-c statement_timeout=…`, and its documentation says so — so an
/// implementation that only honoured `SET` would leave every sea-orm
/// application unprotected while looking correct from `psql`.
///
/// Both spellings are accepted: the parameter on its own, which PostgreSQL
/// allows for any GUC, and inside `options`.
/// The server-wide default `statement_timeout`, in milliseconds; 0 is none
/// (`--statement-timeout-ms`). A session that asks for its own (startup
/// packet, role setting, `SET`) has that instead, and a tenant's cap still
/// bounds both.
static DEFAULT_STATEMENT_TIMEOUT_MS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub fn set_default_statement_timeout_ms(ms: u64) {
    DEFAULT_STATEMENT_TIMEOUT_MS.store(ms, Ordering::Relaxed);
}

/// A native statement's bound: its listener's (the request timeout, or
/// none for a gateway's connection) and the server's `statement_timeout`
/// (`--statement-timeout-ms`), whichever is shorter. Native statements ran
/// under the listener's alone: a server started with a 30 s statement
/// timeout let a gateway's native statement wait on a lock for ever, and
/// every statement on its table queued behind it.
pub(crate) fn native_statement_limit(listener: Option<std::time::Duration>) -> Option<std::time::Duration> {
    let server = default_statement_timeout().map(std::time::Duration::from_millis);
    match (listener, server) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// The client of the running native request has gone, as rastcp's probe of
/// its connection sees it (`rastcp::peer`); `None` outside a native request.
fn native_peer_watch() -> Option<Box<dyn Fn() -> bool + Send + Sync>> {
    let probe = rastcp::peer::current()?;
    Some(Box::new(move || probe.gone()))
}

fn default_statement_timeout() -> Option<u64> {
    match DEFAULT_STATEMENT_TIMEOUT_MS.load(Ordering::Relaxed) {
        0 => None,
        ms => Some(ms),
    }
}

fn startup_statement_timeout(parameters: &HashMap<String, String>) -> Option<u64> {
    startup_time_setting(parameters, "statement_timeout")
}

/// `lock_timeout` as the StartupMessage asked for it, spelled either way
/// [`startup_statement_timeout`] accepts.
fn startup_lock_timeout(parameters: &HashMap<String, String>) -> Option<u64> {
    startup_time_setting(parameters, "lock_timeout")
}

/// `statement_memory` as the StartupMessage (or the role's `ALTER ROLE …
/// SET`) asked for it, in bytes: `options=-c statement_memory=256MB`.
fn startup_statement_memory(parameters: &HashMap<String, String>) -> Option<u64> {
    startup_setting(parameters, "statement_memory", parse_memory_setting)
}

/// The settings `ALTER ROLE … SET` takes (R2): the ones a session reads at
/// its start, where the role's value stands in for one the client did not
/// send. Any other parameter is refused rather than kept and ignored.
pub(crate) const ROLE_SETTINGS: &[&str] = &["statement_timeout", "lock_timeout", "statement_memory", ShapeChangeMode::SETTING];

/// Whether `value` is one `param` (of [`ROLE_SETTINGS`]) takes.
pub(crate) fn role_setting_valid(param: &str, value: &str) -> bool {
    match param {
        "statement_timeout" | "lock_timeout" => parse_statement_timeout(value).is_some(),
        "statement_memory" => parse_memory_setting(value).is_some(),
        p if p == ShapeChangeMode::SETTING => ShapeChangeMode::parse(value).is_some(),
        _ => false,
    }
}

/// The StartupMessage parameters with `role`'s `ALTER ROLE … SET` values
/// filled in where the client sent none, as PostgreSQL lets a client's own
/// startup options override the role's. Borrowed unchanged for a role with
/// none, the usual case.
async fn with_role_settings<'a>(
    database: &Arc<Database>,
    role: &str,
    parameters: &'a HashMap<String, String>,
) -> std::borrow::Cow<'a, HashMap<String, String>> {
    let settings = crate::auth::role_settings(database, role).await;
    if settings.is_empty() {
        return std::borrow::Cow::Borrowed(parameters);
    }
    let mut merged = parameters.clone();
    for (param, value) in settings {
        let in_options = parameters.get("options").is_some_and(|o| o.contains(param.as_str()));
        if !merged.contains_key(&param) && !in_options {
            merged.insert(param, value);
        }
    }
    std::borrow::Cow::Owned(merged)
}

/// A role's `ALTER ROLE … SET` values as a session's startup settings
/// (`statement_timeout`, `lock_timeout`, `rdb.shape_change`,
/// `statement_memory`), read as a StartupMessage carrying them is read: for
/// a native connection, which has no StartupMessage to merge them into.
pub(crate) type StartupSettings = (Option<u64>, Option<u64>, Option<ShapeChangeMode>, Option<u64>);

pub(crate) fn role_startup_settings(settings: &[(String, String)]) -> StartupSettings {
    let parameters: HashMap<String, String> = settings.iter().cloned().collect();
    (
        startup_statement_timeout(&parameters),
        startup_lock_timeout(&parameters),
        startup_shape_change(&parameters),
        startup_statement_memory(&parameters),
    )
}

/// A time setting (`name`, milliseconds) from the StartupMessage: the
/// parameter on its own, or `-c name=value` inside `options`.
fn startup_time_setting(parameters: &HashMap<String, String>, setting_name: &str) -> Option<u64> {
    startup_setting(parameters, setting_name, parse_statement_timeout)
}

/// `rdb.shape_change` as the StartupMessage asked for it (Q2):
/// `options=-c rdb.shape_change=error`, or the parameter on its own.
fn startup_shape_change(parameters: &HashMap<String, String>) -> Option<ShapeChangeMode> {
    startup_setting(parameters, ShapeChangeMode::SETTING, ShapeChangeMode::parse)
}

/// A setting from the StartupMessage, read by `parse`: the parameter on its
/// own, or `-c name=value` inside `options`. The first spelling that parses
/// wins.
fn startup_setting<T>(
    parameters: &HashMap<String, String>,
    setting_name: &str,
    parse: impl Fn(&str) -> Option<T>,
) -> Option<T> {
    if let Some(direct) = parameters.get(setting_name) {
        if let Some(value) = parse(direct) {
            return Some(value);
        }
    }

    // `-c name=value`, `-cname=value` and `--name=value`, space separated. A
    // backslash escapes a space, which is how libpq carries a value containing
    // one; nothing here needs that, but consuming it keeps the split honest.
    let options = parameters.get("options")?;
    let mut fields: Vec<String> = Vec::new();
    let mut current = String::new();
    let mut escaped = false;
    for ch in options.chars() {
        if escaped {
            current.push(ch);
            escaped = false;
        } else if ch == '\\' {
            escaped = true;
        } else if ch.is_whitespace() {
            if !current.is_empty() {
                fields.push(std::mem::take(&mut current));
            }
        } else {
            current.push(ch);
        }
    }
    if !current.is_empty() {
        fields.push(current);
    }

    let mut index = 0usize;
    while index < fields.len() {
        let field = fields[index].as_str();
        // `-c` with the setting in the next field, or joined to it.
        let setting = if field == "-c" || field == "--" {
            index += 1;
            fields.get(index).map(String::as_str)
        } else if let Some(rest) = field.strip_prefix("--") {
            Some(rest)
        } else {
            field.strip_prefix("-c")
        };
        if let Some((name, value)) = setting.and_then(|s| s.split_once('=')) {
            if name.trim().eq_ignore_ascii_case(setting_name) {
                if let Some(parsed) = parse(value) {
                    return Some(parsed);
                }
            }
        }
        index += 1;
    }
    None
}

/// Who a session is, as established at start-up.
///
/// `superuser` is a snapshot of the role at login, as PostgreSQL's is for the
/// life of a session. Under `trust` nobody proves anything, so the name is
/// whatever the client sent and `authenticated` is false; `superuser` is then
/// what that role is (`auth::trust_login`), true only for a superuser role,
/// the bootstrap role, or any name while the database has no roles at all
/// (so the first account can be created).
#[derive(Clone, Debug)]
struct Principal {
    name: String,
    superuser: bool,
    /// Whether the name was proven with a credential. False under `trust`.
    authenticated: bool,
}

impl Principal {
    /// Whether this session may run a server-administration statement: a
    /// superuser's alone. Not having authenticated is no longer one: under
    /// `trust` every session was an administrator.
    fn may_administer(&self) -> bool {
        self.superuser
    }
}

/// The verb of a statement that administers the server rather than the data,
/// or `None` for an ordinary statement.
///
/// These change who can log in, which databases exist, where files are
/// written, or how the process is configured — what PostgreSQL reserves for a
/// superuser (or `CREATEDB`, which this engine does not model separately).
/// Recognised by leading keywords so the check sits in one place ahead of
/// every dispatch path, rather than in each handler where one could be
/// forgotten. The `SHOW` forms are deliberately absent: reading the state is
/// not administering it. `SHOW BRANCH` and `SHOW STANDBY` are the exceptions,
/// each for the reason given at its line.
pub(crate) fn privileged_statement(stmt: &str) -> Option<&'static str> {
    // Only the leading words decide, so only they are upper-cased, each into
    // a buffer on the stack: the whole text was copied to the heap for this
    // on every statement of every protocol. A word too long for the buffer
    // is no keyword below, and reads as none.
    fn upper<'a>(word: Option<&str>, buf: &'a mut [u8; 16]) -> &'a str {
        match word {
            Some(w) if w.len() <= buf.len() && w.is_ascii() => {
                let out = &mut buf[..w.len()];
                out.copy_from_slice(w.as_bytes());
                out.make_ascii_uppercase();
                std::str::from_utf8(out).unwrap_or("")
            }
            _ => "",
        }
    }
    let trimmed = stmt.trim();
    let mut words = trimmed.split_whitespace();
    let (mut b1, mut b2, mut b3) = ([0u8; 16], [0u8; 16], [0u8; 16]);
    let first = upper(Some(words.next()?), &mut b1);
    let second = upper(words.next(), &mut b2);
    match (first, second) {
        ("CREATE", "ROLE") | ("CREATE", "USER") => Some("CREATE ROLE"),
        ("ALTER", "ROLE") | ("ALTER", "USER") => Some("ALTER ROLE"),
        ("DROP", "ROLE") | ("DROP", "USER") => Some("DROP ROLE"),
        ("CREATE", "DATABASE") => Some("CREATE DATABASE"),
        ("DROP", "DATABASE") => Some("DROP DATABASE"),
        // Branches are databases: making, replacing, swapping and merging
        // one is administering the catalogue. `SHOW BRANCHES` only reads.
        ("CREATE", "BRANCH") => Some("CREATE BRANCH"),
        ("DROP", "BRANCH") => Some("DROP BRANCH"),
        ("RESET", "BRANCH") => Some("RESET BRANCH"),
        ("PROMOTE", "BRANCH") => Some("PROMOTE BRANCH"),
        // Not T-SQL's `MERGE branch USING …`, a table's MERGE.
        ("MERGE", "BRANCH") if !trimmed.split_whitespace().any(|w| w.eq_ignore_ascii_case("USING")) => Some("MERGE BRANCH"),
        // Not a read of state like the other `SHOW` forms: a diff reads the
        // rows of the branch, its base and its parent — databases whose
        // accounts this session may not hold — and names their keys.
        ("SHOW", "BRANCH") => Some("SHOW BRANCH DIFF"),
        // Every statement the importer takes, by its own predicate
        // (`migrate::sql::is_import_statement`: the first word is IMPORT),
        // `DATABASE` being optional to it. Gated on the two words, `IMPORT
        // FROM POSTGRES …` ran for any role: a database made, and the server
        // made to connect wherever the statement said.
        ("IMPORT", _) => Some("IMPORT DATABASE"),
        ("SET", "CONFIG") => Some("SET CONFIG"),
        ("SET", "FILTER") | ("RESET", "FILTER") => Some("SET FILTER"),
        // Reading what ran is not administration, and `SHOW QUERIES` is
        // deliberately not here. Throwing it away for every other session is.
        ("RESET", "QUERY") => Some("RESET QUERY STATS"),
        ("BACKUP", _) => Some("BACKUP"),
        ("RESTORE", _) => Some("RESTORE"),
        // Restores the archive and reads every value back: superuser's.
        ("VERIFY", "BACKUP") => Some("VERIFY BACKUP"),
        // A standby writes another server's database into this one's
        // location and can make it a database here. Its status is
        // administration's too, unlike the other `SHOW`s: it names the
        // other servers' prefixes this one reads.
        ("STANDBY", _) | ("SHOW", "STANDBY") => Some("STANDBY"),
        // Placing or moving one of this database's tables onto a location
        // or store already registered is this database's business; adding
        // a location (a path the server writes to) or a store is the
        // server's.
        // Any of them, `SHOW STORAGE` included, for another database (`…
        // FOR DATABASE <name>`) is the operator's.
        // Without storage pools there is no such statement to place a
        // table with, so every `STORAGE` statement stays the server's.
        #[cfg(feature = "storage_pools")]
        ("STORAGE", _) | ("SHOW", "STORAGE") if crate::core::storage::sql::for_database(trimmed).is_some() => Some("STORAGE"),
        #[cfg(feature = "storage_pools")]
        ("STORAGE", "PLACE") | ("STORAGE", "MOVE") | ("STORAGE", "SET") | ("STORAGE", "REBALANCE") => Some("STORAGE PLACE"),
        ("STORAGE", _) => Some("STORAGE"),
        ("REPLICATION", _) => Some("REPLICATION"),
        // The key/value store's server-level commands: they change the
        // process's settings, write files, or empty every database at once.
        // Reading the settings (`KV CONFIG GET`) is not administering them.
        ("KV", "FLUSHALL") => Some("KV FLUSHALL"),
        ("KV", "SAVE") | ("KV", "BGSAVE") => Some("KV SAVE"),
        ("KV", "CONFIG") => match upper(words.next(), &mut b3) {
            "GET" => None,
            _ => Some("KV CONFIG"),
        },
        // A shard's side of a move (sharding-plan.md B2): it changes which
        // rows this server answers for.
        ("SHARD", _) => Some("SHARD"),
        _ => None,
    }
}

async fn send_startup_responses<S>(stream: &mut S, pid: i32, key: i32) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    // AuthenticationOk was already sent by `authenticate`; sending it twice
    // would leave a client waiting for parameters that never came.
    send_parameter_status(stream, "server_version", "16.3").await?;
    send_parameter_status(stream, "server_version_num", "160003").await?;
    send_parameter_status(stream, "client_encoding", "UTF8").await?;
    send_parameter_status(stream, "DateStyle", "ISO, MDY").await?;
    send_parameter_status(stream, "standard_conforming_strings", "on").await?;
    send_parameter_status(stream, "TimeZone", "UTC").await?;
    send_backend_key_data(stream, pid, key).await?;
    send_ready_for_query(stream, b'I').await?;
    Ok(())
}

async fn run_message_loop<S>(
    catalog: Arc<DatabaseCatalog>,
    database: &Arc<Database>,
    auth: AuthConfig,
    principal: Principal,
    limits: ConnectionLimits,
    stream: &mut S,
    // `statement_timeout` and `lock_timeout` from the StartupMessage.
    // And `rdb.shape_change` (Q2), when the StartupMessage named one.
    // And `statement_memory`, in bytes, when it named one.
    startup_timeouts: (Option<u64>, Option<u64>, Option<ShapeChangeMode>, Option<u64>),
    // The process id `BackendKeyData` gave the session.
    backend_pid: i32,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut state = SessionState::new(catalog, database.name.clone(), auth, principal, limits);
    state.backend_pid = backend_pid;
    // Applied before the first statement, so a driver that set it at connection
    // time is protected by it from the very first query rather than from
    // whenever it happens to issue a `SET`.
    state.statement_timeout_ms = startup_timeouts.0;
    state.lock_timeout_ms = startup_timeouts.1;
    if let Some(mode) = startup_timeouts.2 {
        state.shape_change = mode;
    }
    state.statement_memory = startup_timeouts.3;
    state.startup_settings = startup_timeouts;
    // A connection that drops mid-transaction must not leave it running: it
    // would hold back reclamation forever and its versions would never resolve.
    // The loop returns from several places, so the cleanup is a guard rather
    // than a line at the end.
    //
    // A statement that panics unwinds out of the loop; caught here so the
    // cleanup below runs for it too, rather than the task dying with the
    // transaction left `InProgress` — which holds `oldest_active`, and with
    // it every snapshot horizon and every vacuum, for the life of the process.
    let result = {
        use futures::FutureExt;
        match std::panic::AssertUnwindSafe(run_message_loop_inner(database, &mut state, stream))
            .catch_unwind()
            .await
        {
            Ok(result) => result,
            Err(payload) => {
                // The panic's own message, so the next occurrence names its
                // cause: a client sees only the socket closing (sqlx reports
                // "UnexpectedEof"), and this line is all that is left.
                let message = payload
                    .downcast_ref::<&str>()
                    .map(|s| s.to_string())
                    .or_else(|| payload.downcast_ref::<String>().cloned())
                    .unwrap_or_else(|| "<non-string panic payload>".to_string());
                log::error!("a statement panicked; closing the connection: {}", message);
                Err(io::Error::other(format!("a statement panicked: {}", message)))
            }
        }
    };
    if let Some(t) = state.transaction.take() {
        log::info!(
            "connection closed with transaction {} open; rolling it back",
            t.id
        );
        // `Database::abort_transaction`, not the manager's `abort`: the latter
        // ends the transaction but leaves its row and key locks in the lock
        // table and its replication buffers in the capture map.
        database.block_ddl_abort(t.id).await;
        t.abort_unless_aborted(database);
        t.owner.release();
    }
    // The session's temporary tables go with it.
    temp_tables::drop_all(database, &mut state).await;
    result
}

/// The transaction a statement opened for itself (a data-modifying CTE
/// outside a block), aborted when dropped unless the statement closed it.
///
/// The statement returns early from several places — an unsupported CTE, a
/// failed derived table, a failed catalog view, a client write error — and
/// none of those used to end it, so it stayed `InProgress` forever and held
/// back `oldest_active` for the life of the process. Dropping also covers a
/// panic unwinding through.
struct OwnedStatementTx<'a> {
    database: &'a Arc<Database>,
    tx: Option<TxId>,
}

impl OwnedStatementTx<'_> {
    /// The statement closes the transaction itself from here on.
    fn disarm(&mut self) {
        self.tx = None;
    }
}

impl Drop for OwnedStatementTx<'_> {
    fn drop(&mut self) {
        if let Some(tx) = self.tx.take() {
            let wrote = self.database.transactions.wrote_family(tx);
            self.database.abort_transaction(tx);
            if wrote {
                flush_outcomes(self.database);
            }
        }
    }
}

async fn run_message_loop_inner<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // Every read below ends once the server ends its sessions.
    let mut ends_with_server = EndsWithServer::new(stream, SessionsEnd::server_for(&state.catalog));
    let stream = &mut ends_with_server;
    // Whether the last thing sent was a `ReadyForQuery`, i.e. the session is
    // waiting for the client to start something rather than in the middle of
    // an extended-query batch. The idle timeouts run only then, as in
    // PostgreSQL, which arms them where it sends `ReadyForQuery`: a client
    // between `Parse` and `Sync` is mid-request, not idle. Startup ended with
    // one, so the session begins idle.
    let mut ready = true;

    // Frames already read off the socket, ahead of the one being handled
    // (`read_ahead`, at an `Execute`): handled, in order, before anything more
    // is read.
    let mut pending: std::collections::VecDeque<(u8, Vec<u8>)> = std::collections::VecDeque::new();

    // This session's flag for the shutdown drain (`SessionsEnd::end_quiet`).
    let quiet = SESSION_QUIET.try_with(|q| q.clone()).ok().flatten();

    loop {
        let (tag, payload) = match pending.pop_front() {
            Some((tag, payload)) => ([tag], payload),
            None => {
                let mut tag = [0u8; 1];
                // The timer covers only this wait — the read of the first byte of the
                // next message. A statement that runs for an hour is never subject to
                // it, because nothing is being read while it runs. Output is already
                // flushed here (`ReadyForQuery` flushes), so the timer is not spent
                // waiting on a slow reader either.
                //
                // Cancelling the read is safe: a one-byte `read_exact` that has not
                // completed has consumed nothing, so a message arriving as the timer
                // fires is not torn.
                let idle = if ready { state.idle_limit() } else { None };
                // Quiet while it waits with nothing open: the drain may end it.
                if let Some(q) = &quiet {
                    q.store(ready && state.transaction.is_none(), Ordering::Release);
                }
                let deadline = idle.map(|(limit, kind)| (tokio::time::Instant::now() + limit, kind));
                // A listening session is sent its notifications while it waits
                // (`notify`), as drivers' listen loops wait for them; the read
                // goes on after each.
                enum Woke {
                    Read(io::Result<usize>),
                    Note(Option<notify::Note>),
                    Idle,
                }
                let read = loop {
                    let woke = {
                        let read_next = stream.read_exact(&mut tag);
                        let listener = state.listener.as_mut();
                        tokio::select! {
                            read = read_next => Woke::Read(read),
                            note = async {
                                match listener {
                                    Some(l) => l.rx.recv().await,
                                    None => std::future::pending().await,
                                }
                            } => Woke::Note(note),
                            _ = async {
                                match deadline {
                                    Some((at, _)) => tokio::time::sleep_until(at).await,
                                    None => std::future::pending().await,
                                }
                            } => Woke::Idle,
                        }
                    };
                    match woke {
                        Woke::Read(read) => {
                            if let Some(q) = &quiet {
                                q.store(false, Ordering::Release);
                            }
                            break read;
                        }
                        Woke::Note(Some(note)) => {
                            notify::send_note(stream, &note).await?;
                            stream.flush().await?;
                        }
                        Woke::Note(None) => {}
                        Woke::Idle => {
                            let (_, kind) = deadline.expect("woken by its deadline");
                            return terminate_idle_session(database, state, stream, kind).await;
                        }
                    }
                };
                // The end of the stream (or a read the shutdown broke) while
                // the server is ending its sessions (`SessionsEnd`): the
                // block is rolled back and the client told 57P01, on the
                // write half the shutdown left open.
                if read.is_err() && SessionsEnd::ending_for(&state.catalog) {
                    return terminate_session(
                        database,
                        state,
                        stream,
                        "57P01",
                        "terminating connection due to administrator command",
                    )
                    .await;
                }
                match read {
                    Ok(_) => {}
                    Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(()),
                    Err(e) => return Err(e),
                }
                let payload = read_frame_body(stream, tag[0]).await?;
                (tag, payload)
            }
        };
        // Whether handling this message ends with a `ReadyForQuery`: a simple
        // query and a `Sync` always do, the batch messages never do, and an
        // unknown message does unless it falls in a discard window, where it
        // is dropped without a reply.
        ready = match tag[0] {
            b'Q' | b'S' => true,
            b'P' | b'B' | b'D' | b'E' | b'C' | b'H' | SYSTEM_STATEMENT_TAG => false,
            _ => !state.error_in_batch,
        };
        // The announcement covers the very next message only, and only a
        // `Query`: anything else between the two cancels it.
        if tag[0] != b'Q' && tag[0] != SYSTEM_STATEMENT_TAG {
            state.system_next = false;
        }

        // An error opens a discard window that only `Sync` closes.
        //
        // Everything between the two is read off the socket and dropped
        // without a reply, exactly as PostgreSQL does. Three tags still run:
        // `Sync` ends the window, `Terminate` ends the connection, and a
        // simple `Query` is a unit of its own — it carries no `Sync`, answers
        // itself with a `ReadyForQuery`, and so must never be discarded. This
        // test runs *before* the dispatch below, so exempting `Query` here is
        // what lets it reach the arm that clears the window; without the
        // exemption a simple query issued after any failed statement was
        // dropped and the client waited for a reply that would never come.
        if state.error_in_batch && !matches!(tag[0], b'S' | b'X' | b'Q') {
            continue;
        }

        match tag[0] {
            b'Q' => {
                // A simple query is a unit of its own, not part of a batch.
                state.error_in_batch = false;
                state.message_us = crate::core::statement_clock::wall_us();
                let query = read_cstring(&payload);
                state.system_statement = std::mem::take(&mut state.system_next);
                let handled = handle_simple_query(database, state, stream, query).await;
                state.system_statement = false;
                handled?;
                state.copy_in_ran = false;
                // And it closes its own window: it has already answered with
                // `ReadyForQuery`. A failure inside it (`fail_statement` sets
                // the flag) otherwise left the window open, so the *next*
                // extended batch was discarded up to its Sync and the client
                // read a bare `ReadyForQuery` where it expected ParseComplete.
                state.error_in_batch = false;
            }
            // Extended query protocol (Parse/Bind/Describe/Execute/Sync/...)
            b'P' => {
                if let Err(e) = handle_parse(database, state, stream, &payload).await {
                    return Err(malformed_message(stream, "Parse", e).await);
                }
            }
            b'B' => {
                if let Err(e) = handle_bind(database, state, stream, &payload).await {
                    return Err(malformed_message(stream, "Bind", e).await);
                }
            }
            b'D' => {
                handle_describe(database, state, stream, &payload).await?;
            }
            b'E' => {
                state.message_us = crate::core::statement_clock::wall_us();
                // Several `Execute`s before one `Sync` are one implicit
                // transaction in PostgreSQL: they commit together at the
                // Sync, or an error rolls back every one. Whether this
                // statement starts such a batch is read off the frames after
                // it, so a lone statement keeps its own autocommit path. The
                // frames are read first: the Sync after a lone statement is
                // read either way, and only a batch pays for looking at the
                // statement (a portal lookup, its first word).
                //
                // The end of input before any boundary is a batch too: the
                // client went (or the shutdown ended the session) before its
                // Sync, and PostgreSQL commits only at the Sync, so the
                // statement runs in the implicit block the session's end
                // then rolls back. Autocommitted, it would have kept the
                // first statement of a batch cut off after it.
                let batch = matches!(read_ahead(stream, &mut pending).await?, Some(b'E') | None);
                if state.transaction.is_none()
                    && !state.error_in_batch
                    && portal_sql(state, &payload).is_some_and(|sql| {
                        // A multi-action ALTER TABLE is one statement: all of
                        // its actions or none, even alone. Certified DDL runs
                        // in a block even alone.
                        // Never one a block refuses (a partition restructure's
                        // `FOR (…), FOR (…)` is commas, not actions).
                        // A lone statement of a session whose default
                        // is SERIALIZABLE is a serializable transaction
                        // too, and only a block is recorded (`mvcc::ssi`).
                        opens_an_implicit_block(&sql)
                            && (batch
                                || state.default_isolation == IsolationLevel::Serializable
                                || certified_ddl(&sql)
                                || crate::core::sql_scan::is_multi_action_alter(&sql))
                    })
                {
                    open_implicit_block(database, state);
                }
                handle_execute(database, state, stream, &payload).await?;
                note_ran_in_implicit_block(state);
                if std::mem::take(&mut state.copy_in_ran)
                    && let Some(at) = pending.iter().position(|(tag, _)| *tag == b'S')
                {
                    pending.remove(at);
                }
            }
            b'C' => {
                handle_close(state, stream, &payload).await?;
            }
            b'S' => {
                // Sync: indicates end of an extended-query batch. The status
                // byte reports whether a block is open, which is how a driver
                // knows its BEGIN took effect.
                //
                // This is also what closes the discard window opened by an
                // error earlier in the batch.
                state.error_in_batch = false;
                // And the batch's implicit transaction, if it had one:
                // committed, or rolled back when a statement in it failed.
                close_implicit_block(database, state, stream).await?;
                // Outside a block, Sync ends the implicit transaction and with
                // it every portal's suspended result, as in PostgreSQL. Inside
                // one, a suspended portal lives until the block ends.
                if state.transaction.is_none() {
                    for info in state.portals.values_mut() {
                        info.suspended = None;
                    }
                }
                let status = state.ready_status();
                send_ready_for_query(stream, status).await?;
            }
            b'H' => {
                // Flush: send everything buffered so far (see `wire_out`).
                stream.flush().await?;
            }
            b'X' => return Ok(()),
            // A front end's catalogue statement follows (see the tag). No
            // reply: the `Query` answers for both.
            SYSTEM_STATEMENT_TAG if PROXIED_SESSION.try_with(|_| ()).is_ok() && payload.is_empty() => {
                state.system_next = true;
            }
            _ => {
                send_error_response(
                    stream,
                    "0A000",
                    &format!("unsupported frontend message type '{}'", tag[0] as char),
                )
                .await?;
                let status = state.ready_status();
                send_ready_for_query(stream, status).await?;
            }
        }
    }
}

/// Which idle timeout is running while a session waits for its next message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum IdleKind {
    /// `idle_in_transaction_session_timeout`: a block is open, failed or not.
    InTransaction,
    /// `idle_session_timeout`: no block is open.
    Session,
}

/// Ends a session whose idle timeout expired, the way PostgreSQL does: the
/// open block, if any, is rolled back, then a `FATAL` says why, then the
/// connection closes.
///
/// The rollback comes first, so a client that has read the error can rely on
/// the transaction being gone — not still in progress for however long the
/// connection's teardown takes.
async fn terminate_idle_session<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    kind: IdleKind,
) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    let (sqlstate, message) = match kind {
        IdleKind::InTransaction => (
            "25P03",
            "terminating connection due to idle-in-transaction timeout",
        ),
        IdleKind::Session => ("57P05", "terminating connection due to idle-session timeout"),
    };
    terminate_session(database, state, stream, sqlstate, message).await
}

/// Ends the session with a FATAL `sqlstate`, its open block rolled back
/// first: an idle timeout's, or shutdown's 57P01.
async fn terminate_session<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    sqlstate: &str,
    message: &str,
) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    if let Some(t) = state.transaction.take() {
        log::info!("{}; rolling back transaction {}", message, t.id);
        state.end_block_settings(&t);
        // What `ROLLBACK` does, row locks and replication buffers included:
        // releasing what the idle block holds is the point of the timeout.
        database.block_ddl_abort(t.id).await;
        t.abort_unless_aborted(database);
        t.owner.release();
    } else {
        log::info!("{}", message);
    }
    // Bounded: the client may be the reason the session went idle, and one
    // that has stopped reading would otherwise keep this session — and its
    // connection slot — for as long as it keeps the socket. An error here is
    // returned only to be logged; the connection closes either way.
    bounded_final_write(
        SESSION_END_WRITE_BOUND,
        send_fatal_error_response(stream, sqlstate, message),
    )
    .await
}

struct SessionState {
    /// Every database this process serves.
    ///
    /// Carried by the session rather than passed down, because `CREATE
    /// DATABASE` is recognised at the bottom of the statement path while the
    /// catalogue is resolved at the top of the connection.
    catalog: Arc<DatabaseCatalog>,
    /// The database this session connected to. `DROP DATABASE` needs it: a
    /// session may not drop the database it is sitting in.
    database_name: String,
    /// How this server authenticates, and what to seed a newly created
    /// database's role catalogue with — without which `CREATE DATABASE` would
    /// produce a database nobody could log into.
    auth: AuthConfig,
    /// Who this session is, and whether it proved it.
    principal: Principal,
    /// The session user while `SET ROLE` acts as another role (roles plan
    /// R2); `RESET ROLE` returns to it.
    session_user: Option<Principal>,
    // statement name -> info
    statements: HashMap<String, StatementInfo>,
    /// Learned parses of simple-query `SELECT`s, by their text with the
    /// compared values taken out ([`text_template`]): what a prepared
    /// statement learns, for a client that sends text.
    text_shapes: HashMap<StdArc<str>, TextShape>,
    // portal name -> info
    portals: HashMap<String, PortalInfo>,
    /// The explicit transaction this session is inside, if any.
    ///
    /// `None` means autocommit: each statement gets a transaction of its own.
    transaction: Option<SessionTransaction>,
    /// What `SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL` or
    /// `SET default_transaction_isolation` set, and what a `BEGIN` with no
    /// level of its own inherits.
    default_isolation: IsolationLevel,
    /// What `SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY` or `SET
    /// default_transaction_read_only` set, and what a `BEGIN` with no access
    /// mode of its own inherits.
    default_read_only: bool,
    /// `SET statement_timeout` for this session, in milliseconds.
    ///
    /// `None` means the session never set one; zero means explicitly disabled,
    /// which is PostgreSQL's default and its way of spelling "no limit". Kept
    /// as milliseconds because that is the unit `SHOW` reports when the value
    /// carries no unit of its own.
    statement_timeout_ms: Option<u64>,
    /// `SET lock_timeout` for this session, in milliseconds: how long one
    /// table-lock wait may last before it fails with 55P03. `None` never set
    /// and zero both mean no bound, PostgreSQL's default (§7: a bounded
    /// default would fail long migrations under load).
    lock_timeout_ms: Option<u64>,
    /// `SET statement_memory` for this session, in bytes: past it a
    /// statement ends with 53200 (`cancel::StatementCancel::charge`). `None`
    /// takes the server's `--statement-memory`; zero is no budget.
    statement_memory: Option<u64>,
    /// `SET partition_trace = on`: a NOTICE per statement naming the
    /// partitions it routed to and why (docs/partitioning.md §2).
    partition_trace: bool,
    /// `SET synchronous_commit = off` for this session, if it set one.
    ///
    /// `None` means follow the server, which is what a session that never asks
    /// does — and what `RESET synchronous_commit` puts it back to. Per session
    /// because that is where the choice belongs: a bulk load can give up the
    /// last few milliseconds of durability without every other connection
    /// having to.
    synchronous_commit: Option<bool>,
    /// A transaction owned by the statement currently running, rather than by a
    /// block.
    ///
    /// One statement can need several writes to share a transaction without a
    /// `BEGIN` around them — a data-modifying CTE and the statement it feeds are
    /// one statement, and committing the CTE separately leaves its writes behind
    /// when the outer half fails.
    statement_tx: Option<TxId>,
    /// Whether the statement currently running has reported an error.
    ///
    /// A block records this as `failed`, but a statement outside one has nowhere
    /// to put it — and the CTE wrapper needs the answer to decide whether to
    /// commit the transaction it opened.
    statement_failed: bool,
    /// Set while a statement the wire can replay whole runs: a write
    /// conflict it ends in is not reported but noted in
    /// `deferred_conflict`, and the statement replayed (`run_statement`).
    defer_conflict: bool,
    /// The statement just run ended in a write conflict `defer_conflict`
    /// held back.
    deferred_conflict: bool,
    /// Whether an error has been reported in the extended-query batch now in
    /// flight, so the rest of it can be discarded.
    ///
    /// The protocol requires it: after an error the server "discards messages
    /// until a Sync message is reached, then issues ReadyForQuery and returns
    /// to normal message processing". Answering them instead is not a
    /// cosmetic deviation. The replies are ones the client never asked for, so
    /// it reads them as answers to its *next* query — decoding whatever
    /// arrives against the wrong column list. Where that lands on a 4-byte
    /// read the client does not error, it panics inside its buffer reader
    /// ("advance out of bounds: the len is 0 but advancing by 4"), which is
    /// what a pipelining client saw whenever a statement in a batch failed.
    ///
    /// Cleared by `Sync`, which ends the batch, and by a simple `Query`, which
    /// is a unit of its own.
    error_in_batch: bool,
    /// When the message running now arrived, microseconds since the Unix
    /// epoch: a simple Query's, or an Execute's. PostgreSQL stamps the
    /// message, so every statement of one Query reads it as
    /// `statement_timestamp()`, and a block begun in it as `now()`
    /// (`statement_clock`).
    message_us: i64,
    /// The message of the failure `statement_failed` records, for the
    /// boundary log line. The client received it; without it here, a runner
    /// that swallows statement errors (a migration tool reporting only its
    /// own transaction state) leaves the journal with a statement and no
    /// reason.
    statement_error: Option<String>,
    /// The SQLSTATE the failed statement was answered with, beside
    /// `statement_error`: a statement run inside another (a partition's
    /// part of a parent's) reports it as its own.
    statement_sqlstate: Option<String>,
    /// A statement this session runs for a view statement of its own (a
    /// materialized view's table DDL, a rename's): the view guards on table
    /// DDL let it through (`rql::views`).
    view_internal: bool,
    /// A statement `declared_partition_statements` wrote for a partition or
    /// for the parent itself: not carried to the partitions again, and not
    /// asked for the privilege the statement it stands for was asked for.
    partition_internal: bool,
    /// A session of the engine's own (a branch merge's [`branch_merge`]
    /// side): the catalogue guard lets its statements reach the `__rdb_*`
    /// catalogues and `rdb_roles` (`privileges::catalog_refusal`). Never set
    /// for a session a client opened; `view_internal` is not this, since a
    /// trigger's body and a view's query run under that one.
    system_catalog: bool,
    /// The statements of the simple query being run were sent by a front
    /// end (MySQL, SQL Server) for its own catalogue, announced by a
    /// [`SYSTEM_STATEMENT_TAG`] message just before it: the catalogue guard
    /// lets them through. Only a proxied session ([`PROXIED_SESSION`])
    /// accepts the announcement, so no client can send it.
    system_statement: bool,
    /// The announcement arrived and the next message is a `Query`.
    system_next: bool,
    /// The materialized view a `REFRESH` is filling: the one write to a
    /// materialized view expansion lets through.
    refreshing_materialized: Option<String>,
    /// This session's `nextval` results, for `currval` and `lastval`
    /// (`rql::sequence::session`).
    sequence_values: StdArc<std::sync::Mutex<crate::core::rql::sequence::session::SessionSequences>>,
    /// The tables whose triggers are held off while this session writes the
    /// rows they were run for (`trigger_exec`).
    triggers_suppressed: Vec<String>,
    /// Set when a statement run for this one (`run_internal_ddl`) made DDL
    /// the block undoes: the statement's table locks are then the block's,
    /// kept to its end, as for the block's own DDL.
    kept_ddl_locks: bool,
    /// This session's temporary tables (`temp_tables`).
    temp_tables: Vec<temp_tables::TempTable>,
    /// What this session's temporary tables' real names are made unique by.
    temp_session: u64,
    /// A `COPY … FROM STDIN` ran: the `Sync` an extended-query client sent
    /// behind its `Execute`, which PostgreSQL ignores during the copy, was
    /// read ahead before it and is dropped once (the client's next `Sync`,
    /// after its `CopyDone`, is the one answered). Answered too, it was a
    /// second `ReadyForQuery` the client did not expect, and the connection
    /// broke on its next statement.
    copy_in_ran: bool,
    /// The run-time parameters nothing here acts on (`application_name`,
    /// `search_path`, a custom `myapp.x`), as `SET` gave them: `SHOW` and
    /// `current_setting` read back what was set, as in PostgreSQL. They were
    /// acknowledged and dropped, so `SHOW application_name` was empty after
    /// a `SET` of it.
    settings: HashMap<String, String>,
    /// `PREPARE`d statements by name (`sql_prepare`).
    sql_prepared: HashMap<String, sql_prepare::Prepared>,
    /// What a `pg_dump` session's catalogue queries are answered from
    /// (`pg_dump`), built once for the transaction it reads in.
    dump_model: Option<(TxId, StdArc<pg_dump::DumpModel>)>,
    /// The schema changes a `DO` block or an `EXECUTE` of a prepared
    /// statement ran on this statement's behalf, for a branch's DDL log
    /// (`branch::note_ddl`): the client statement itself (`DO …`, `EXECUTE
    /// q`) is no DDL to the log. Drained at the end of `execute_recorded`.
    branch_ddl: Vec<String>,
    /// The client statement running, and how many characters precede it in
    /// the text the client sent (`None`: its positions cannot be told, as
    /// for a string rewritten before it was split). An error's position
    /// (`error_position`) counts from the start of that text.
    error_text: String,
    error_base: Option<usize>,
    /// The channels this session listens on and its notifications' queue
    /// (`notify`), from its first `LISTEN`.
    listener: Option<notify::Listener>,
    /// The advisory locks this session holds (`advisory`), let go when it
    /// ends.
    advisory: advisory::Held,
    /// The process id the session was given in `BackendKeyData`, which a
    /// notification it raises carries.
    backend_pid: i32,
    /// The server's connection limits: what `RESET` returns the idle timeouts
    /// to, and what `SHOW max_connections` reports.
    limits: ConnectionLimits,
    /// `idle_in_transaction_session_timeout` for this session. Zero disables
    /// it.
    idle_in_transaction_timeout: Duration,
    /// `idle_session_timeout` for this session. Zero disables it.
    idle_session_timeout: Duration,
    /// `rdb.shape_change` for this session (`docs/persistent-indexes.md` §7,
    /// Q2): what an `Execute` whose result no longer has the shape its
    /// statement was described with answers. See [`ShapeChangeMode`].
    shape_change: ShapeChangeMode,
    /// Set by an `Execute` whose learned parse the executor found stale
    /// after its lock (`prepared::STALE_PLAN`): the statement ran from its
    /// text instead, and the parse is learned again.
    stale_plan: bool,
    /// A learned write's text for the statement about to run, taken at the
    /// top of the statement path (`learned_write`, `run_learned_write`).
    learned_write: Option<(String, learned_write::Kind, String)>,
    /// Set while a prepared write is watched: what the statement path hands
    /// the executor (`learned_write::Capture`).
    write_capture: Option<learned_write::Capture>,
    /// What the StartupMessage set (`statement_timeout`, `lock_timeout`,
    /// `rdb.shape_change`): the values `RESET ALL` returns them to, as in
    /// PostgreSQL, where a connection option is the session's default.
    startup_settings: (Option<u64>, Option<u64>, Option<ShapeChangeMode>, Option<u64>),
    /// The session serves a native-protocol connection's transaction block
    /// (`native_session`), not a PostgreSQL client: a statement's engine
    /// answer is kept whole in `native_result` instead of being encoded as
    /// `DataRow`s, because the native protocol carries the engine's own
    /// typed rows and a text rendering of them could not be turned back.
    native_capture: bool,
    /// The engine's answer to the statement just run, under
    /// `native_capture`: the bytes the native protocol sends as they are.
    native_result: Option<Vec<u8>>,
}

/// `rdb.shape_change`: what an `Execute` sends when the statement's result
/// is not the shape its `Describe` told the client (`docs/persistent-indexes.md`
/// §7, Q2; findings L7, L10, L13).
///
/// The default is `auto` (Q1, decided by the owner after B8's driver matrix,
/// finding L10): no driver works in both fixed modes. sqlx never re-prepares
/// on 0A000 (memory `sqlx-ignores-0a000`) and needs the `RowDescription`;
/// pgjdbc and npgsql heal from 0A000 by preparing again and fail on a
/// `RowDescription` they did not ask for. `auto` answers each by what it does.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum ShapeChangeMode {
    /// Behaviour-based (slice B8b): a statement's first stale use answers as
    /// `error` (0A000 with `R=RevalidateCachedQuery`); executed again without
    /// a new Parse (a driver that does not re-prepare, sqlx), it answers as
    /// `rowdescription` from then on. A new Parse is a new statement and
    /// starts over; so does a new `Describe` of it, which refreshes what the
    /// client caches.
    #[default]
    Auto,
    /// A fresh `RowDescription` ahead of the rows, on every `Execute` until
    /// the client describes again. Never 0A000.
    RowDescription,
    /// PostgreSQL's `0A000 cached plan must not change result type`, which
    /// pgjdbc, npgsql and psycopg answer by preparing again. Raised before
    /// the statement runs when the shape moved before it; when the shape
    /// moves while it waits for its lock (finding L7) a read, or anything in
    /// a block (whose error aborts it), still gets 0A000, but an autocommit
    /// write that has already committed gets the `RowDescription` instead:
    /// an error then would invite the client to apply the write again.
    Error,
}

impl ShapeChangeMode {
    const SETTING: &'static str = "rdb.shape_change";

    fn parse(value: &str) -> Option<Self> {
        let v = value.trim().trim_matches('\'').trim_matches('"').trim();
        if v.eq_ignore_ascii_case("auto") || v.eq_ignore_ascii_case("default") {
            Some(ShapeChangeMode::Auto)
        } else if v.eq_ignore_ascii_case("rowdescription") {
            Some(ShapeChangeMode::RowDescription)
        } else if v.eq_ignore_ascii_case("error") {
            Some(ShapeChangeMode::Error)
        } else {
            None
        }
    }

    fn name(self) -> &'static str {
        match self {
            ShapeChangeMode::Auto => "auto",
            ShapeChangeMode::RowDescription => "rowdescription",
            ShapeChangeMode::Error => "error",
        }
    }
}

impl ShapeChangeMode {
    /// The fixed mode `info`'s next stale use answers by: this session mode,
    /// with `auto` resolved for the statement (`error` until it has been
    /// refused once, `rowdescription` after).
    fn resolved_for(self, info: &StatementInfo) -> ShapeChangeMode {
        match self {
            ShapeChangeMode::Auto if info.shape_refused => ShapeChangeMode::RowDescription,
            ShapeChangeMode::Auto => ShapeChangeMode::Error,
            fixed => fixed,
        }
    }
}

impl SessionState {
    /// The resolved mode for `stmt_name` ([`ShapeChangeMode::resolved_for`])
    /// when a `Describe` told it a shape; `None` for a statement never told
    /// one, which no change can make stale, so the common prepared path
    /// (a client that never describes) checks nothing. One map lookup.
    fn told_shape_mode(&self, stmt_name: &str) -> Option<ShapeChangeMode> {
        let info = self.statements.get(stmt_name)?;
        info.described.as_ref()?;
        Some(self.shape_change.resolved_for(info))
    }

    /// Records that `stmt_name` was answered 0A000 for a stale shape, so
    /// `auto` answers its next stale use without a new Parse with a
    /// `RowDescription`.
    fn note_shape_refused(&mut self, stmt_name: &str) {
        if let Some(info) = self.statements.get_mut(stmt_name) {
            info.shape_refused = true;
        }
    }
}

impl Default for IsolationLevel {
    fn default() -> Self {
        IsolationLevel::ReadCommitted
    }
}

/// How much a transaction is insulated from concurrent ones.
///
/// The engine offers two behaviours, not four. `READ COMMITTED` takes a fresh
/// snapshot per statement; the stricter levels take one for the transaction.
/// `READ UNCOMMITTED` is accepted and behaves as `READ COMMITTED`, which is what
/// PostgreSQL does — a dirty read is permitted by the standard, not required,
/// and this engine cannot produce one.
///
/// `SERIALIZABLE` is `REPEATABLE READ`'s snapshot plus the dependency
/// tracking of `core::mvcc::ssi`, which fails a transaction (40001) rather
/// than let write skew commit. Under `--serializable snapshot` it is parsed
/// as `REPEATABLE READ`, as it ran before that module ([`serializable_level`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum IsolationLevel {
    ReadCommitted,
    RepeatableRead,
    Serializable,
}

impl IsolationLevel {
    /// Whether the level reads under one snapshot for the transaction.
    fn pins_snapshot(self) -> bool {
        self != IsolationLevel::ReadCommitted
    }
}

/// The level `SERIALIZABLE` asks for: itself, or `REPEATABLE READ` when the
/// server was started with `--serializable snapshot`.
fn serializable_level() -> IsolationLevel {
    if crate::core::mvcc::ssi::enforced() { IsolationLevel::Serializable } else { IsolationLevel::RepeatableRead }
}

/// Fixes the snapshot of the block `id` at `level`, if the level has one. A
/// serializable block is recorded first: `ssi::begin` comes before the
/// snapshot (see that module's "Order with the snapshot").
fn fix_snapshot(database: &Database, id: TxId, level: IsolationLevel) {
    if level == IsolationLevel::Serializable {
        database.transactions.ssi.begin(id);
    }
    if level.pins_snapshot() {
        database.transactions.pin_snapshot(id);
    }
}

/// The characteristics named on a `BEGIN`, `START TRANSACTION`, `SET
/// TRANSACTION` or `SET SESSION CHARACTERISTICS AS TRANSACTION`.
#[derive(Debug, Default, PartialEq)]
struct TransactionModes {
    level: Option<IsolationLevel>,
    read_only: Option<bool>,
}

impl TransactionModes {
    /// Parses a transaction-mode list: `ISOLATION LEVEL …`, `READ WRITE`,
    /// `READ ONLY`, `[NOT] DEFERRABLE`, separated by commas or spaces.
    ///
    /// Every mode is either applied or refused. The list used to be matched as
    /// a handful of exact strings, so `BEGIN READ ONLY` was a syntax error while
    /// `SET TRANSACTION READ ONLY` was acknowledged and ignored — the second
    /// being the worse of the two. `DEFERRABLE` is accepted and means nothing
    /// here, as in PostgreSQL outside `SERIALIZABLE READ ONLY`.
    fn parse(modes: &str) -> Result<Self, String> {
        let mut out = Self::default();
        let words: Vec<&str> = modes
            .split(|c: char| c.is_whitespace() || c == ',')
            .filter(|w| !w.is_empty())
            .collect();
        let mut i = 0;
        while i < words.len() {
            match words[i] {
                "isolation" => {
                    if words.get(i + 1) != Some(&"level") {
                        return Err("ISOLATION must be followed by LEVEL".to_string());
                    }
                    let (level, width) = match (words.get(i + 2), words.get(i + 3)) {
                        (Some(&"serializable"), _) => (serializable_level(), 1),
                        (Some(&"repeatable"), Some(&"read")) => (IsolationLevel::RepeatableRead, 2),
                        (Some(&"read"), Some(&"committed"))
                        | (Some(&"read"), Some(&"uncommitted")) => {
                            (IsolationLevel::ReadCommitted, 2)
                        }
                        _ => return Err("unrecognised isolation level".to_string()),
                    };
                    out.level = Some(level);
                    i += 2 + width;
                }
                "read" => {
                    out.read_only = Some(match words.get(i + 1) {
                        Some(&"only") => true,
                        Some(&"write") => false,
                        _ => return Err("READ must be followed by ONLY or WRITE".to_string()),
                    });
                    i += 2;
                }
                "deferrable" => i += 1,
                "not" if words.get(i + 1) == Some(&"deferrable") => i += 2,
                // `SET TRANSACTION SNAPSHOT 'id'`: a snapshot exported by
                // another session (Debezium's table copy, from its slot's
                // creation). None is exported here: the transaction takes
                // its own, and a row committed between the slot and the copy
                // reaches the consumer twice, which applying by key absorbs
                // (docs/logical-replication.md).
                "snapshot" if words.get(i + 1).is_some_and(|w| w.starts_with('\'') && w.ends_with('\'') && w.len() >= 2) => i += 2,
                other => return Err(format!("unrecognised transaction mode {:?}", other)),
            }
        }
        Ok(out)
    }
}

/// A savepoint established inside a block.
struct Savepoint {
    /// As the client named it. PostgreSQL allows a name to be reused: the newest
    /// one shadows the older, and rolling back to it leaves the older standing.
    name: String,
    /// The sub-transaction opened for it. Writes after this point carry this id.
    id: TxId,
    /// The session's `synchronous_commit` when this savepoint was established.
    ///
    /// `ROLLBACK TO` restores it, as PostgreSQL does: a `SET LOCAL` made after
    /// the savepoint is undone along with the writes it accompanied.
    synchronous_commit: Option<bool>,
    /// How many DDL steps the block had registered when this was set
    /// (`database::block_ddl`): `ROLLBACK TO` undoes the ones after.
    ddl_steps: usize,
}

/// An open `BEGIN` block.
struct SessionTransaction {
    id: TxId,
    /// `NOTIFY`s raised in the block, sent when it commits (`notify`) and
    /// dropped with it when it does not.
    notifies: Vec<(String, String)>,
    /// What to put `SessionState::synchronous_commit` back to when this block
    /// ends, if a `SET LOCAL` inside it changed the value.
    ///
    /// `None` means no `SET LOCAL` happened and nothing is owed. `Some(prev)`
    /// holds the value from *before* the first one, so a second `SET LOCAL` in
    /// the same block does not overwrite the restore target with its
    /// predecessor's value.
    local_synchronous_commit: Option<Option<bool>>,
    /// `idle_in_transaction_session_timeout` from before the first `SET
    /// LOCAL` of it in this block, to be put back when it ends. Same shape and
    /// reason as `local_synchronous_commit`.
    ///
    /// One record per setting rather than one for the pair: a shared record
    /// would make a `SET LOCAL` of one timeout also restore the other, and so
    /// silently undo a plain session `SET` of it made later in the block.
    local_idle_in_transaction: Option<Duration>,
    /// The same for `idle_session_timeout`.
    local_idle_session: Option<Duration>,
    /// `default_transaction_isolation` from before the first `SET LOCAL` of
    /// it in this block, put back when the block ends.
    local_default_isolation: Option<IsolationLevel>,
    /// The same for `default_transaction_read_only`.
    local_default_read_only: Option<bool>,
    /// The plain run-time parameters `SET LOCAL` set in this block
    /// (`SessionState::settings`), gone with it.
    local_settings: HashMap<String, String>,
    /// Whether a statement has run in this block (anything past the SET,
    /// SHOW and transaction-control statements answered above the engine).
    /// After it the level is fixed: PostgreSQL refuses a change with 25001
    /// ("must be called before any query"), and a `SET` that pinned a
    /// snapshot mid-block made the block READ COMMITTED for its first part
    /// and REPEATABLE READ after, which neither level promises.
    queried: bool,
    /// The level this block runs at.
    level: IsolationLevel,
    /// `BEGIN READ ONLY` / `SET TRANSACTION READ ONLY`: writes in this block
    /// are refused with `25006`. Enforced rather than accepted and ignored —
    /// a client that asked for a read-only block and got a read-write one
    /// reported as read-only has no way to find out.
    read_only: bool,
    /// Savepoints established in this block, oldest first.
    ///
    /// A stack, because `ROLLBACK TO` names one and discards everything after
    /// it, and `RELEASE` merges one and everything after it into what is below.
    savepoints: Vec<Savepoint>,
    /// While a statement of the block runs past
    /// `Database::block_ddl_prepare`: how many DDL steps the block had before
    /// it. A failure then forgets the tables it was to create and did not
    /// (`Database::block_ddl_unmade`), before anything is undone.
    ddl_mark: Option<usize>,
    /// Set once a statement in the block has failed.
    ///
    /// PostgreSQL rejects everything after that until the block is closed, and
    /// clients depend on it: the alternative is a transaction that commits
    /// having silently skipped the statement that did not work.
    failed: bool,
    /// The block is PostgreSQL's implicit transaction, not a `BEGIN`: the
    /// statements of one extended-query batch (several `Execute`s before one
    /// `Sync`) or of one multi-statement simple query, which commit together
    /// at the batch's end or, on an error, roll back together. Each used to
    /// commit on its own, so a batch whose third statement failed kept its
    /// first two, where PostgreSQL keeps neither. A `BEGIN` inside one makes
    /// it explicit (`implicit` false), as PostgreSQL does.
    implicit: bool,
    /// Statements of an implicit block that completed: rolled back with the
    /// one that failed, which the client is told (a NOTICE at the block's
    /// end, `close_implicit_block`), since each was answered as a success.
    ran: usize,
    /// When the block began, microseconds since the Unix epoch: what `now()`
    /// reads in every statement of it (`statement_clock`).
    started_us: i64,
    /// The block's transaction was aborted at its error (R3, slice B6): with
    /// no savepoint open, an error ends the block at once, as PostgreSQL's
    /// TBLOCK_ABORT does, releasing its locks, its keys in flight and its
    /// wait-for edges then rather than at the client's ROLLBACK. The block
    /// stays open and failed (25P02) until COMMIT (which reports ROLLBACK)
    /// or ROLLBACK, which find nothing left to abort.
    aborted: bool,
    /// The database the block runs in, for the abort at the error.
    database: Arc<Database>,
    /// The block's lock owner (its root), released when the block ends: by
    /// each ending path after its last durability step and before it replies
    /// (finding L4), and by the drop on any path that forgets to.
    owner: crate::core::mvcc::owner::OwnerRelease,
}

impl SessionTransaction {
    /// Ends the block's transaction at its error (R3): aborted, its outcome
    /// made durable when it wrote (nothing on disk may carry a running id
    /// nobody will end), and its owner's locks released (row and key locks
    /// go with the abort). The block stays failed; closing it later finds
    /// nothing to undo.
    fn abort_now(&mut self) {
        if self.aborted {
            return;
        }
        self.aborted = true;
        let wrote = self.database.transactions.wrote_family(self.id);
        self.database.abort_transaction(self.id);
        if wrote {
            flush_outcomes(&self.database);
        }
        self.owner.release_held();
    }

    /// Aborts the block's transaction unless its error already did (R3);
    /// for every path that closes a failed or abandoned block.
    fn abort_unless_aborted(&self, database: &Arc<Database>) {
        if self.aborted {
            return;
        }
        let wrote = database.transactions.wrote_family(self.id);
        database.abort_transaction(self.id);
        if wrote {
            flush_outcomes(database);
        }
    }
}

impl SessionState {
    fn new(
        catalog: Arc<DatabaseCatalog>,
        database_name: String,
        auth: AuthConfig,
        principal: Principal,
        limits: ConnectionLimits,
    ) -> Self {
        Self {
            limits,
            idle_in_transaction_timeout: limits.idle_in_transaction_session_timeout,
            idle_session_timeout: limits.idle_session_timeout,
            catalog,
            database_name,
            auth,
            principal,
            session_user: None,
            statements: HashMap::new(),
            text_shapes: HashMap::new(),
            portals: HashMap::new(),
            transaction: None,
            default_isolation: IsolationLevel::default(),
            default_read_only: false,
            statement_timeout_ms: None,
            lock_timeout_ms: None,
            statement_memory: None,
            partition_trace: false,
            synchronous_commit: None,
            statement_tx: None,
            statement_failed: false,
            defer_conflict: false,
            deferred_conflict: false,
            error_in_batch: false,
            message_us: crate::core::statement_clock::wall_us(),
            statement_error: None,
            statement_sqlstate: None,
            view_internal: false,
            partition_internal: false,
            system_catalog: false,
            system_statement: false,
            system_next: false,
            refreshing_materialized: None,
            sequence_values: StdArc::default(),
            triggers_suppressed: Vec::new(),
            kept_ddl_locks: false,
            temp_tables: Vec::new(),
            temp_session: fastrand::u64(..),
            copy_in_ran: false,
            settings: HashMap::new(),
            sql_prepared: HashMap::new(),
            dump_model: None,
            branch_ddl: Vec::new(),
            error_text: String::new(),
            error_base: Some(0),
            listener: None,
            advisory: advisory::Held::new(),
            backend_pid: 0,
            shape_change: ShapeChangeMode::default(),
            stale_plan: false,
            learned_write: None,
            write_capture: None,
            startup_settings: (None, None, None, None),
            native_capture: false,
            native_result: None,
        }
    }

    /// `RESET ALL`: every setting a `SET` stores back to its session
    /// default, the transaction characteristics included. A pool clears a
    /// connection this way (`DISCARD ALL` runs it) before the next borrower
    /// gets it: refused, as it was, a `SET default_transaction_isolation`
    /// one borrower made decided every later borrower's blocks.
    ///
    /// Inside a block it is a session-level `SET` of each, so a `SET LOCAL`
    /// made earlier in the block no longer puts its old value back at the
    /// block's end, as in PostgreSQL.
    fn reset_all(&mut self) {
        let (statement_timeout, lock_timeout, shape_change, statement_memory) = self.startup_settings;
        self.statement_memory = statement_memory;
        self.default_isolation = IsolationLevel::default();
        self.default_read_only = false;
        self.statement_timeout_ms = statement_timeout;
        self.lock_timeout_ms = lock_timeout;
        self.partition_trace = false;
        self.synchronous_commit = None;
        self.idle_in_transaction_timeout = self.limits.idle_in_transaction_session_timeout;
        self.idle_session_timeout = self.limits.idle_session_timeout;
        self.shape_change = shape_change.unwrap_or_default();
        self.settings.clear();
        if let Some(t) = self.transaction.as_mut() {
            t.local_settings.clear();
            t.local_synchronous_commit = None;
            t.local_idle_in_transaction = None;
            t.local_idle_session = None;
            t.local_default_isolation = None;
            t.local_default_read_only = None;
        }
    }

    /// Whether a commit in this session waits for its `fdatasync`.
    ///
    /// The session's own setting when it has made one, and the server's
    /// otherwise — read fresh each time, so `SET CONFIG wal.synchronous_commit`
    /// reaches connections that were already open.
    fn synchronous_commit(&self) -> bool {
        self.synchronous_commit
            .unwrap_or_else(crate::synchronous_commit)
    }

    /// Puts back what a `SET LOCAL` inside `t` changed.
    ///
    /// Called from every path that closes a block — both COMMIT arms and
    /// ROLLBACK — because a setting that outlived its block would be the
    /// opposite of what `LOCAL` asked for, and for `synchronous_commit` that
    /// means silently running later transactions at a durability nobody chose.
    fn end_block_settings(&mut self, t: &SessionTransaction) {
        // The block's `pg_advisory_xact_lock`s go with it.
        self.advisory.end_block();
        if let Some(previous) = t.local_synchronous_commit {
            self.synchronous_commit = previous;
        }
        if let Some(previous) = t.local_idle_in_transaction {
            self.idle_in_transaction_timeout = previous;
        }
        if let Some(previous) = t.local_idle_session {
            self.idle_session_timeout = previous;
        }
        if let Some(previous) = t.local_default_isolation {
            self.default_isolation = previous;
        }
        if let Some(previous) = t.local_default_read_only {
            self.default_read_only = previous;
        }
    }

    /// The idle timeout to run while waiting for the next message, if one is
    /// set for the state the session is in.
    ///
    /// Inside a block — including one that has failed and is waiting for its
    /// `ROLLBACK`, which still pins its snapshot — that is
    /// `idle_in_transaction_session_timeout`; outside one,
    /// `idle_session_timeout`. PostgreSQL draws the same line.
    fn idle_limit(&self) -> Option<(Duration, IdleKind)> {
        let (limit, kind) = if self.transaction.is_some() {
            (self.idle_in_transaction_timeout, IdleKind::InTransaction)
        } else {
            (self.idle_session_timeout, IdleKind::Session)
        };
        (!limit.is_zero()).then_some((limit, kind))
    }

    /// The transaction status byte for `ReadyForQuery`.
    ///
    /// Clients read this to know whether they are in a block — sqlx and psql
    /// both track it — so reporting `I` throughout would make an open
    /// transaction invisible to the driver.
    fn ready_status(&self) -> u8 {
        match &self.transaction {
            None => b'I',
            Some(t) if t.failed => b'E',
            Some(_) => b'T',
        }
    }

    /// The transaction a statement should run in, or `None` for autocommit.
    ///
    /// Inside a savepoint that is the savepoint's sub-transaction, so its writes
    /// can be discarded on their own.
    fn current_tx(&self) -> Option<TxId> {
        // A statement-owned transaction wins: it exists only while that
        // statement runs, and everything it does belongs to it.
        self.statement_tx.or_else(|| {
            self.transaction
                .as_ref()
                .map(|t| t.savepoints.last().map(|sp| sp.id).unwrap_or(t.id))
        })
    }
}

/// Where a prepared `SELECT` stands on the way to skipping the text path.
/// See `core::rql::prepared` for why it takes two observed executions.
#[derive(Default)]
enum PreparedSelect {
    /// Not yet looked at, or a schema change since.
    #[default]
    Unknown,
    /// Watched once; the next execution with different values checks it.
    Candidate(Box<PreparedLearned>),
    /// Watched this many times without a template: each value occurred
    /// more than once in the clause. Past [`DERIVE_TRIES`], the text path for
    /// good, so a statement that cannot teach stops paying for the watch.
    Retry(u8),
    /// Checked: executions with values of the same classes use the parse.
    Ready(Box<PreparedLearned>),
    /// The text path is the only path for this statement.
    Ineligible,
}

struct PreparedLearned {
    /// Schema generation it was learned at. Any schema change starts over.
    generation: u64,
    table_name: String,
    /// The parse, `WHERE` clause blanked; the template supplies it.
    query_row: crate::core::rql::lexer_query::QueryRows,
    shape: String,
    template: crate::core::rql::prepared::WhereTemplate,
    /// Each value's literal as first seen, so the check runs with different
    /// ones, and the class every value must keep.
    literals: Vec<String>,
    classes: Vec<u8>,
    fields: Option<LearnedFields>,
    scales: Option<LearnedScales>,
    /// Per value, whether it is pinned: it held the same literal on both
    /// verifying executions (a constant of the statement, `AND status <>
    /// 'gone'`, which a text template reads as a value like any other), so
    /// nothing showed where another literal would go. The parse answers
    /// only executions that bring that same literal (`literals`) there; one
    /// that brings another is watched, and unpins the value if the template
    /// places it right. Empty when no value is pinned.
    pinned: Vec<bool>,
    /// Per value, whether it shares its literal with another value of the
    /// statement (`WhereTemplate::derive_tied`): which of them stands where
    /// is not known, so the parse answers only executions that bring each
    /// such value the literal it was derived with (`literals`); any other
    /// runs as text. Two constants of one value, `q >= 0 AND t > 0`, are
    /// the case. Empty when no value is tied.
    tied: Vec<bool>,
    /// How many times the statement had been watched without a template
    /// when this one was derived: carried on when its tied values come
    /// apart, so a statement whose values merely repeat by chance (`IN (7,
    /// 7, 8)`, other values every time) stops being watched after a few.
    tries: u8,
    /// Per value, whether it is an item of a plain `IN` list
    /// (`prepared::listed_params`); empty when the statement has none. An
    /// item is only ever a whole number or a plain string: a list with a
    /// fraction in it is compared item by item at the wider type, which the
    /// text path decides from the values.
    listed: Vec<bool>,
    /// A run with exactly these literals made exactly this parse again: the
    /// same statement text, so its parse is the same function of the same
    /// schema, as a statement with no values at all is cached on. A
    /// candidate so marked answers those literals, and only those, from its
    /// parse; other values still need the verifying run.
    exact: bool,
    /// On a partitioned table, the full-key point shape's route derivation,
    /// learned with the parse and checked against `route_where` on both
    /// verifying executions (S16b). Reset with everything else on a schema
    /// change.
    route: Option<crate::core::rql::prepared::RoutePlan>,
    /// On a plain table, the full-key point shape's index derivation
    /// ([`LearnedIndex`]).
    index: LearnedIndex,
    /// The statement's express plan (`core::rql::express`), made from the
    /// parse and a ready `index` the first time it is asked for
    /// ([`express_plan`]). Emptied wherever either changes.
    express: crate::core::rql::express::ExpressSlot,
    /// The shape epoch of the instance both verifying executions read
    /// (§7 `shape_epoch`, Q7). The executor re-checks it after the lock: a
    /// change while a run waited takes the text path in the same `Execute`.
    shape_epoch: u64,
    /// What `SHOW QUERY STATS` records an execution of this statement under,
    /// worked out once rather than from each execution's text
    /// (`query_stats::ShapeStats`). Kept across the verifying executions;
    /// a schema change starts it over with everything else.
    #[cfg(feature = "query_stats")]
    stats: StdArc<crate::core::query_stats::ShapeStats>,
}

/// A cached parse to run instead of the statement text, and the description
/// the text path sent its rows under.
struct PreparedRun {
    rows: Box<crate::core::rql::prepared::PreparedRows>,
    fields: Option<LearnedFields>,
    scales: Option<LearnedScales>,
    /// The statement's express plan (`core::rql::express`) and this
    /// execution's values as written, when the lane may answer it in the
    /// executor's place ([`express_for`]).
    express: Option<(StdArc<crate::core::rql::express::ExpressPlan>, Vec<String>)>,
    /// The learned statement's, for `query_stats::note_shape`.
    #[cfg(feature = "query_stats")]
    stats: StdArc<crate::core::query_stats::ShapeStats>,
}

/// A learned statement's result description, shared by every run it answers
/// rather than copied into each (one `String` per column).
pub(crate) type LearnedFields = StdArc<[(String, DbType)]>;
/// A learned statement's result scales; see [`LearnedFields`].
pub(crate) type LearnedScales = StdArc<[u32]>;

struct StatementInfo {
    /// Shared rather than owned: every `Execute` and `Describe` needs the text
    /// while also needing `state` mutably, and a deep copy per message was the
    /// price of that before.
    sql: StdArc<str>,
    param_oids: Vec<i32>,
    /// What the client was last told this statement returns, by a `Describe`
    /// of the statement or of one of its portals. See [`ToldShape`].
    ///
    /// A driver caches the description and does not ask again, so an
    /// `ALTER TABLE` between the describe and a later execute leaves it
    /// decoding rows against a shape that no longer exists — a dropped column
    /// keeps appearing, and every column after it is read from the wrong
    /// place. PostgreSQL refuses that with "cached plan must not change result
    /// type" and drivers re-prepare; this is what makes that check possible.
    ///
    /// Only a `Describe` sets it, never an `Execute`. An `Execute` that sends
    /// a fresh `RowDescription` with its rows has not changed what the client
    /// caches: sqlx applies that description to the one execution and keeps
    /// the old one for the next, so treating it as told left every execute
    /// after the first decoding against the old shape.
    described: Option<ToldShape>,
    /// This statement was answered 0A000 for a stale shape since its Parse
    /// or its last `Describe`: under `rdb.shape_change = auto` its next
    /// stale use answers with a `RowDescription` (slice B8b; see
    /// [`ShapeChangeMode::Auto`]).
    shape_refused: bool,
    /// Remembered `Describe` answers, at most one per kind. See
    /// [`DescribeCacheEntry`].
    describe_cache: Vec<DescribeCacheEntry>,
    /// The cached parse of a prepared `SELECT`, once two executions have
    /// shown the text path makes it. See [`PreparedSelect`].
    prepared: PreparedSelect,
    /// The text the statement path hands the executor for a prepared keyed
    /// write, once two executions have shown it (`learned_write`).
    write: learned_write::Learned,
    /// `value_free_shape` of `sql`, read once at Parse rather than on every
    /// describe.
    value_free: Option<ValueFreeShape>,
    /// The parameter types the last statement describe reported, where the
    /// client declared none (`param_infer`). Bind decodes values as these: a
    /// client encodes each one as the type it was told.
    inferred_oids: Option<Vec<i32>>,
    /// For each parameter, whether it stands, whole, where a text column
    /// takes it (`param_infer`), with the schema generation that was read
    /// under. Bind asks this of every untyped number-looking value, and the
    /// answer is the text's and the schema's alone, so it is worked out once
    /// rather than by tokenizing the statement twice per Bind. Keyed like a
    /// [`DescribeCacheEntry`]: the generation is read before the inference.
    text_slots: Option<(u64, Box<[bool]>)>,
}

/// The column list a `Describe` gave the client, and how it was computed.
#[derive(Clone, Debug)]
struct ToldShape {
    /// The database-wide shape epoch (`Database::shape_epoch`) read before
    /// the answer was computed. While it is still the epoch when a result
    /// has been built (its locks held), the answer is still the shape, and
    /// `Execute` compares nothing (§7: the skip path, read after the lock;
    /// finding L7). One number for every table the statement reads (Q7).
    epoch: u64,
    /// `S` or `P`. `Execute` describes the statement again the same way to
    /// compare: a statement whose shape depends on its values would otherwise
    /// look changed when only the way of asking had.
    kind: u8,
    /// Interned (`statement_intern`): every session described with the same
    /// columns holds the same allocation.
    fields: statement_intern::Fields,
}

/// One `Describe` answer, and everything it was computed from.
///
/// A described type is not just a label: the same field list types the
/// payload, so a stale entry corrupts values rather than names. The key is
/// therefore everything that can change the answer:
///
/// * `kind` — a statement (`S`) is described with stand-ins for its
///   placeholders, a portal (`P`) with its bound values;
/// * `text` — exactly what was described: the statement for `S`, the statement
///   with the portal's values inlined for `P`. `SELECT $1 AS v FROM t` is an
///   integer column for one bound value and text for another, so the values
///   themselves are part of the key, not just their types;
/// * the declared parameter types, which decide how a value is inlined — not
///   stored, because the cache lives in the statement they belong to, and a
///   re-Parse keeps it only when they are identical;
/// * `generation` — the database's schema generation, read *before*
///   describing. Every schema change bumps it once it has completed, so an
///   entry computed against an older shape can never match a later lookup.
///
/// Only a description with columns is kept. "No columns" can stop being true
/// when a table is created, which is not a change to any table's shape.
#[derive(Clone, Debug)]
struct DescribeCacheEntry {
    kind: u8,
    generation: u64,
    /// `None`: the statement's own text (a statement describe, or a portal
    /// with nothing bound). Otherwise the text with the values inlined.
    text: Option<Box<str>>,
    fields: statement_intern::Fields,
}

impl DescribeCacheEntry {
    fn answers(&self, kind: u8, generation: u64, inlined: Option<&str>) -> bool {
        self.kind == kind && self.generation == generation && self.text.as_deref() == inlined
    }
}

/// Longest text a describe answer is remembered for. Past this the statement
/// is mostly values — a wide INSERT … RETURNING — and keeping a copy of it per
/// statement would cost more memory than the describe costs time.
const DESCRIBE_CACHE_MAX_TEXT: usize = 16 * 1024;

#[derive(Clone, Debug, Default)]
struct PortalInfo {
    stmt_name: String,
    result_formats: Vec<i16>,
    /// Values bound by the Bind message, positionally. Inlined into the
    /// statement text at Execute time because the engine parses SQL only.
    ///
    /// Shared, so `Execute` and `Describe` can hold them across their use of
    /// `state` without copying every value.
    params: StdArc<[BoundParam]>,
    /// The rest of a result an `Execute` with a row limit stopped part-way
    /// through. See [`SuspendedResult`].
    suspended: Option<Box<SuspendedResult>>,
}

/// What is left of a portal's result after an `Execute` with a nonzero
/// `max_rows` sent `PortalSuspended`: the messages the statement produced, as
/// the wire bytes they will be sent as, and how far into them the client has
/// been sent. The next `Execute` on the portal resumes from `at` instead of
/// running the statement again.
///
/// Held as encoded messages rather than rows so it is independent of how the
/// result was produced: whatever the statement wrote to the wire is what is
/// paged, in order, untouched — a fresh `RowDescription`, the `DataRow`s, the
/// `CommandComplete` at the end.
#[derive(Clone, Debug, Default)]
struct SuspendedResult {
    bytes: Vec<u8>,
    at: usize,
}

impl SuspendedResult {
    /// What is left once a paged result has been sent in full: the portal is
    /// exhausted, and executing it again answers `CommandComplete` with no rows
    /// — as PostgreSQL does — rather than running the statement afresh. A
    /// client paging until it gets an empty page relies on exactly that; it
    /// was otherwise handed the first page again, forever.
    fn exhausted(sent: &[u8]) -> Self {
        // The `CommandComplete` the statement sent, its count replaced by 0.
        let mut tag = None;
        let mut i = 0usize;
        while i + 5 <= sent.len() {
            let len = i32::from_be_bytes([sent[i + 1], sent[i + 2], sent[i + 3], sent[i + 4]]);
            let end = (i + 1 + len.max(4) as usize).min(sent.len());
            if sent[i] == b'C' {
                let body = &sent[i + 5..end];
                let text = String::from_utf8_lossy(body.split(|b| *b == 0).next().unwrap_or(&[]));
                let verb = text.split_whitespace().next().unwrap_or("SELECT").to_string();
                tag = Some(if verb == "INSERT" { "INSERT 0 0".to_string() } else { format!("{} 0", verb) });
            }
            i = end;
        }
        let tag = tag.unwrap_or_else(|| "SELECT 0".to_string());
        let mut bytes = Vec::with_capacity(tag.len() + 6);
        bytes.push(b'C');
        bytes.extend_from_slice(&((tag.len() + 5) as i32).to_be_bytes());
        bytes.extend_from_slice(tag.as_bytes());
        bytes.push(0);
        // `at` is left at 0 and never advanced past this one message: every
        // later Execute replays it.
        SuspendedResult { bytes, at: usize::MAX }
    }
}

/// A stream that keeps what is written to it instead of sending it, and reads
/// from the real stream. Lets `Execute` run a statement exactly as it always
/// does and page the result afterwards.
struct CaptureWrites<'a, S> {
    inner: &'a mut S,
    out: Vec<u8>,
}

impl<S: AsyncRead + Unpin> AsyncRead for CaptureWrites<'_, S> {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut *self.inner).poll_read(cx, buf)
    }
}

impl<S: Unpin> AsyncWrite for CaptureWrites<'_, S> {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        self.out.extend_from_slice(buf);
        std::task::Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }
}

/// Sends the messages of `result` from `result.at` on, stopping before the
/// `DataRow` that would exceed `max_rows` (0: no limit). Returns `true` when it
/// stopped early — `PortalSuspended` has then been sent and `result.at` points
/// at the first row still owed.
async fn send_result_window<S>(
    stream: &mut S,
    result: &mut SuspendedResult,
    max_rows: i32,
) -> io::Result<bool>
where
    S: AsyncWrite + Unpin,
{
    let bytes = &result.bytes;
    let start = result.at;
    let mut i = start;
    let mut rows = 0i32;
    while i + 5 <= bytes.len() {
        let tag = bytes[i];
        let len = i32::from_be_bytes([bytes[i + 1], bytes[i + 2], bytes[i + 3], bytes[i + 4]]);
        if tag == b'D' {
            if max_rows > 0 && rows == max_rows {
                stream.write_all(&bytes[start..i]).await?;
                result.at = i;
                // PortalSuspended.
                send_message(stream, b's', &[]).await?;
                return Ok(true);
            }
            rows += 1;
        }
        i += 1 + (len.max(4) as usize);
    }
    stream.write_all(&bytes[start..]).await?;
    result.at = bytes.len();
    Ok(false)
}

async fn handle_parse<S>(
    database: &Database,
    state: &mut SessionState,
    stream: &mut S,
    payload: &[u8],
) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    // Parse message payload:
    // cstring stmt_name, cstring query, i16 param_count, [i32 param_oid]...
    let (stmt_name, i) = read_cstring_owned(payload, 0)?;
    let (query, i) = read_cstring_owned(payload, i)?;
    let (param_count, mut i) = read_count_from(payload, i)?;

    let mut param_oids = Vec::with_capacity(param_count);
    for _ in 0..param_count {
        let (oid, next) = read_i32_be_from(payload, i)?;
        i = next;
        // Postgres uses OID=0 to mean "unspecified"; keep as-is.
        param_oids.push(oid);
    }

    // Stored with escape and dollar-quoted strings already rewritten as the
    // standard strings they mean, so describing, inlining and executing it all
    // read one kind of literal; see `sql_scan`.
    let (query, failed) = match crate::core::sql_scan::normalize_string_literals(&query) {
        Ok(std::borrow::Cow::Borrowed(_)) => (query, None),
        Ok(std::borrow::Cow::Owned(text)) => (text, None),
        Err(e) => (query, Some(("22025", e))),
    };
    // An `INSERT … VALUES` whose tuples do not fit their columns is refused
    // here, at parse, as PostgreSQL refuses it (42601). Prepared, its extra
    // placeholder was inferred as `text` and the client failed binding a
    // value the server would never take. Decided synchronously, and one
    // await for both refusals: this future sits inside the connection's,
    // whose type is at the compiler's recursion limit.
    let failed = failed.or_else(|| insert_arity_refusal_of(database, &query).map(|r| ("42601", r.to_string())));
    if let Some((code, message)) = failed {
        return fail_statement(state, stream, code, &message).await;
    }

    // Re-preparing the identical text with the identical parameter types — an
    // unnamed statement re-sent with every command — keeps what was learned
    // describing it. Anything else starts afresh.
    let (describe_cache, prepared, text_slots) = match state.statements.remove(&stmt_name) {
        Some(old) if *old.sql == *query && old.param_oids == param_oids => {
            (old.describe_cache, old.prepared, old.text_slots)
        }
        _ => (Vec::new(), PreparedSelect::Unknown, None),
    };
    state.statements.insert(
        stmt_name,
        StatementInfo {
            described: None,
            shape_refused: false,
            // Shared with every other session that prepared the same text.
            sql: statement_intern::sql(&query),
            param_oids,
            value_free: value_free_shape(&query),
            write: learned_write::Learned::default(),
            describe_cache,
            inferred_oids: None,
            text_slots,
            prepared,
        },
    );
    // ParseComplete
    send_message(stream, b'1', &[]).await
}

async fn handle_bind<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    payload: &[u8],
) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    // Bind message payload:
    // cstring portal, cstring stmt, i16 fmt_count, [i16 fmt]...
    // i16 param_count, [i32 len + bytes]..., i16 result_fmt_count, [i16 fmt]...
    let (portal, i) = read_cstring_owned(payload, 0)?;
    let (stmt, i) = read_cstring_owned(payload, i)?;
    let (fmt_count, mut i) = read_count_from(payload, i)?;
    let mut param_formats = Vec::with_capacity(fmt_count);
    for _ in 0..fmt_count {
        let (fmt, next) = read_i16_be_from(payload, i)?;
        param_formats.push(fmt);
        i = next;
    }

    // Parse declared the parameter types; a portal that binds more values than
    // Parse described leaves the extras unspecified (OID 0).
    //
    // A name Parse never saw is an error, not an empty statement: binding it
    // used to answer BindComplete, and the Execute that followed ran whatever
    // the unnamed statement held.
    // The types the client was told at describe, where it declared none.
    let Some(param_oids) = state
        .statements
        .get(&stmt)
        .map(|s| s.inferred_oids.clone().unwrap_or_else(|| s.param_oids.clone()))
    else {
        return fail_statement(
            state,
            stream,
            "26000",
            &format!("prepared statement \"{}\" does not exist", stmt),
        )
        .await;
    };

    let (param_count, mut i) = read_count_from(payload, i)?;
    let mut params = Vec::with_capacity(param_count);
    for idx in 0..param_count {
        let (len, next) = read_i32_be_from(payload, i)?;
        i = next;
        let value = if len < 0 {
            None
        } else {
            let take = len as usize;
            if payload.len() < i + take {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid Bind parameter length",
                ));
            }
            let v = payload[i..i + take].to_vec();
            i += take;
            Some(v)
        };

        // Per protocol: zero formats means all-text, one format applies to
        // every parameter, otherwise formats are positional.
        let format = match param_formats.len() {
            0 => 0,
            1 => param_formats[0],
            _ => param_formats.get(idx).copied().unwrap_or(0),
        };

        params.push(BoundParam {
            value,
            format,
            oid: param_oids.get(idx).copied().unwrap_or(0),
        });
    }

    // An untyped text value that looks like a number is inlined unquoted
    // (`pg_params::push_text_param_literal`), and an unquoted number written
    // into a text column is rendered as its value (`'007'` stored as `7`,
    // `'+15551234'` as `15551234`). A parameter's text is stored as sent, as
    // PostgreSQL stores an unknown-typed value in a text column, so one bound
    // where a text column takes it is typed `text` and quoted. Only a client
    // that declared no type and did not describe the statement (libpq's
    // `PQexecParams`, psql's `\bind`) reaches here with OID 0; the position
    // is read only then.
    let untyped_number = |p: &BoundParam| {
        p.oid == 0
            && p.format == 0
            && p.value
                .as_deref()
                .is_some_and(|v| std::str::from_utf8(v).is_ok_and(crate::pg_params::is_numeric_literal))
    };
    if params.iter().any(untyped_number) {
        // Read before inferring, never after: a schema change landing while
        // the inference runs then leaves the answer under a generation no
        // later Bind will see.
        let generation = database
            .schema_generation
            .load(std::sync::atomic::Ordering::Acquire);
        if let Some(info) = state.statements.get_mut(&stmt) {
            let known = matches!(&info.text_slots, Some((at, slots)) if *at == generation && slots.len() == params.len());
            if !known {
                let placed = param_infer::infer_where_placed(database, &info.sql, &[]);
                // Only where the parameter is the slot's whole value: an
                // operand of an expression there (`$1 + 1`, `-$1`) is the
                // expression's to type, and typed text it made `'007' + 1`
                // refuse where base and PostgreSQL store 8.
                let whole = param_infer::whole_value_params(&info.sql, params.len());
                let slots = (0..params.len())
                    .map(|idx| {
                        whole.get(idx).copied().unwrap_or(false)
                            && matches!(placed.get(idx).copied().flatten(), Some(25 | 1042 | 1043 | 19))
                    })
                    .collect();
                info.text_slots = Some((generation, slots));
            }
            if let Some((_, slots)) = &info.text_slots {
                for (p, text) in params.iter_mut().zip(slots.iter()) {
                    if p.oid == 0 && *text {
                        p.oid = 25;
                    }
                }
            }
        }
    }

    // A binary value with no type (node-postgres binds a `Buffer` so): the
    // type its place gives it, as PostgreSQL reads one, rather than "unsupported
    // binary parameter type OID 0". The statement's inferred types if a
    // Describe made them, else where each parameter stands.
    if params.iter().any(|p| p.oid == 0 && p.format == 1 && p.value.is_some())
        && let Some(info) = state.statements.get(&stmt)
    {
        let placed: Vec<Option<i32>> = match &info.inferred_oids {
            Some(oids) => oids.iter().map(|o| (*o != 0).then_some(*o)).collect(),
            None => param_infer::infer_where_placed(database, &info.sql, &[]),
        };
        for (idx, p) in params.iter_mut().enumerate() {
            if p.oid == 0
                && p.format == 1
                && let Some(Some(oid)) = placed.get(idx)
            {
                p.oid = *oid;
            }
        }
    }

    let (res_fmt_count, mut i) = read_count_from(payload, i)?;
    let mut result_formats = Vec::with_capacity(res_fmt_count);
    for _ in 0..res_fmt_count {
        let (fmt, next) = read_i16_be_from(payload, i)?;
        result_formats.push(fmt);
        i = next;
    }

    // `rdb.shape_change = error` refuses where PostgreSQL does: at Bind
    // (`exec_bind_message` revalidates the cached plan), with no
    // BindComplete and no portal, so a driver reading the reply sees exactly
    // PostgreSQL's sequence (slice B8, the pgjdbc and npgsql replays).
    // Execute checks again, for a change landing between Bind and Execute.
    if state.told_shape_mode(&stmt) == Some(ShapeChangeMode::Error)
        && stale_in_error_mode(database, state, &stmt, &params).await?
    {
        state.note_shape_refused(&stmt);
        return fail_statement(state, stream, "0A000", CACHED_PLAN_CHANGED).await;
    }

    state.portals.insert(
        portal,
        PortalInfo {
            stmt_name: stmt,
            result_formats,
            params: params.into(),
            suspended: None,
        },
    );
    // BindComplete
    send_message(stream, b'2', &[]).await
}

async fn handle_describe<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    payload: &[u8],
) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    // Describe payload: byte ('S'|'P'), cstring name
    if payload.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid Describe payload",
        ));
    }
    let kind = payload[0];
    let (name, _) = read_cstring_owned(payload, 1)?;

    let (stmt_name, result_formats, bound) = match kind {
        b'S' => (name, vec![], StdArc::<[BoundParam]>::from(Vec::new())),
        b'P' => match state.portals.get(&name).map(|info| {
            (info.stmt_name.clone(), info.result_formats.clone(), info.params.clone())
        }) {
            Some(parts) => parts,
            // Not the unnamed portal: describing a name Bind never saw has to
            // say so, or the client caches the shape of some other statement.
            None => {
                return fail_statement(
                    state,
                    stream,
                    "34000",
                    &format!("portal \"{}\" does not exist", name),
                )
                .await;
            }
        },
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid Describe kind",
            ));
        }
    };

    let Some((sql, param_oids)) = state
        .statements
        .get(&stmt_name)
        .map(|s| (s.sql.clone(), s.param_oids.clone()))
    else {
        return fail_statement(
            state,
            stream,
            "26000",
            &format!("prepared statement \"{}\" does not exist", stmt_name),
        )
        .await;
    };

    // A portal's parameters are already bound, so the statement is described
    // with them inlined. Described raw, `SELECT a FROM t WHERE a = $1` does not
    // parse — the placeholder is not a literal — so `describe_query` gave up
    // and the portal was answered with `NoData`. `Execute` then sent the rows
    // anyway, and the client reported "D message without prior T".
    // Read before describing, never after: a schema change that lands while
    // the describe runs then leaves the entry under a generation no later
    // lookup will see. See `DescribeCacheEntry`.
    let generation = database
        .schema_generation
        .load(std::sync::atomic::Ordering::Acquire);
    // Read before describing for the same reason: a shape change landing
    // while the describe runs leaves `told` under an epoch that has already
    // moved, so the next `Execute` compares instead of skipping.
    let epoch = database.shape_epoch();

    // A *statement* describe answers with ParameterDescription first. A
    // *portal* describe must not: its parameters are already bound, and the
    // protocol says the reply is RowDescription or NoData alone. The extra `t`
    // message left libpq reading the description as malformed, which surfaced
    // as "D message without prior T".
    if kind == b'S' {
        // One OID per parameter, each declared one as declared and the rest
        // inferred from where they stand. Reporting the declared list alone
        // told a client that declared nothing that there was nothing to bind.
        // Only a statement with an undeclared parameter has one to infer.
        let scratch = if (param_oids.is_empty() || param_oids.contains(&0)) && has_placeholder(&sql) {
            param_scratch_relations(database, &sql).await
        } else {
            Vec::new()
        };
        // A cast to a domain types its parameter as the domain's base
        // (`$1::posint` is int4): read after the domains' rewrite, where it is
        // `$1::int`. Unrewritten it was an unknown type, so text, and a client
        // binding an integer refused to send it.
        let domain_free = match crate::core::rql::domains::rewrite(database, &sql, state.current_tx()).await {
            Ok(Some(text)) => std::borrow::Cow::Owned(text),
            _ => std::borrow::Cow::Borrowed(&*sql),
        };
        let reported = param_infer::infer(database, &domain_free, &param_oids, &scratch);
        send_parameter_description(stream, &reported).await?;
        if let Some(info) = state.statements.get_mut(&stmt_name) {
            info.inferred_oids = (reported != param_oids).then_some(reported);
        }
    }
    // After the parameters' types are known: a select item that is a
    // placeholder is described at its parameter's type.
    let description = description_now(database, state, &stmt_name, kind, &sql, &bound, generation).await?;

    // Try to produce RowDescription for SELECT; otherwise NoData.
    if let Some((fields, true)) = description {
        if let Some(info) = state.statements.get_mut(&stmt_name) {
            // Remembered so a later `Execute` can tell whether the shape the
            // client cached is still the shape the table has.
            info.described = Some(ToldShape {
                epoch,
                kind,
                fields: fields.clone(),
            });
            info.shape_refused = false;
        }
        describing(database, &sql, send_row_description(stream, &fields, &result_formats)).await?;
        return Ok(());
    }

    send_message(stream, b'n', &[]).await
}

/// What a `Describe` of `kind` answers for `stmt_name` at schema generation
/// `generation`: a remembered answer when one fits, otherwise described afresh
/// and remembered. `bound` is the portal's values for `P`, empty for `S`.
///
/// `Execute` asks this too, after a schema change, so the shape it compares
/// with what the client was told is computed exactly the way the telling was.
async fn description_now(
    database: &Arc<Database>,
    state: &mut SessionState,
    stmt_name: &str,
    kind: u8,
    sql: &str,
    bound: &[BoundParam],
    generation: u64,
) -> io::Result<Option<(statement_intern::Fields, bool)>> {
    let described = description_with(database, state, stmt_name, kind, sql, bound, generation, true).await?;
    // A statement its stand-in values do not describe (a text parameter in
    // arithmetic) is described with its select items typed alone, as before
    // the stand-ins. Boxed: rare, and every describe holds this future.
    let stood_in = || {
        state.statements.get(stmt_name).is_some_and(|s| {
            let oids = s.inferred_oids.as_deref().unwrap_or(&s.param_oids);
            crate::pg_params::statement_describe_text(sql, oids).is_some()
        })
    };
    if described.is_none() && kind == b'S' && bound.is_empty() && stood_in() {
        return Box::pin(description_with(database, state, stmt_name, kind, sql, bound, generation, false)).await;
    }
    Ok(described)
}

/// [`description_now`]; `stand_ins` picks how a statement (`S`) with
/// parameters is read: with values of their types inlined
/// (`pg_params::statement_describe_text`), or with its select items typed
/// alone (`pg_params::statement_select_items_text`).
#[allow(clippy::too_many_arguments)]
async fn description_with(
    database: &Arc<Database>,
    state: &mut SessionState,
    stmt_name: &str,
    kind: u8,
    sql: &str,
    bound: &[BoundParam],
    generation: u64,
    stand_ins: bool,
) -> io::Result<Option<(statement_intern::Fields, bool)>> {
    let lookup = |state: &SessionState, text: Option<&str>| {
        state.statements.get(stmt_name).and_then(|info| {
            info.describe_cache
                .iter()
                .find(|e| e.answers(kind, generation, text))
                .map(|e| e.fields.clone())
        })
    };
    // Decided once, at Parse: whether the values can change the answer.
    let value_free = state.statements.get(stmt_name).and_then(|s| s.value_free);
    let same_shape = value_free == Some(ValueFreeShape::SameShape);
    // A shape the values cannot change is answered before they are inlined:
    // the inlined text is needed only to describe it afresh.
    let early = if same_shape { lookup(state, None) } else { None };
    // A statement is described with its parameters typed as `Execute` will
    // type them (`pg_params::statement_describe_text`).
    let inlined = if early.is_some() {
        None
    } else if bound.is_empty() {
        match kind {
            b'S' => state.statements.get(stmt_name).and_then(|s| {
                let oids = s.inferred_oids.as_deref().unwrap_or(&s.param_oids);
                match stand_ins {
                    true => crate::pg_params::statement_describe_text(sql, oids),
                    false => crate::pg_params::statement_select_items_text(sql, oids),
                }
            }),
            _ => None,
        }
    } else {
        inline_params(sql, bound).ok()
    };
    let query: &str = inlined.as_deref().unwrap_or(sql);
    // What the answer is remembered under: the inlined text, unless the
    // values cannot change it.
    let cache_text = if same_shape { None } else { inlined.as_deref() };
    let cached = early.or_else(|| lookup(state, cache_text));

    let description = match cached {
        Some(fields) => Some((fields, true)),
        // Nothing to describe: the reply is `NoData` whatever the tables hold.
        None if value_free == Some(ValueFreeShape::NoRows) => None,
        None => {
            // The session's values as it runs them (`session_values`); one
            // that fails is left for `Execute` to report.
            let acl = match session_values::names_privilege_function(query) {
                true => crate::core::rql::privileges::load_shared(database, state.current_tx()).await.ok(),
                false => None,
            };
            let with_session = session_rewrite(state, query, acl.as_deref().map(Vec::as_slice), database).ok().flatten();
            let query = with_session.as_deref().unwrap_or(query);
            // `EXECUTE p(…)` is described as the statement it runs.
            let bound = match sql_prepare::parse(query) {
                Some(Ok(sql_prepare::SqlPrepare::Execute { name, args })) => state
                    .sql_prepared
                    .get(&name)
                    .and_then(|p| sql_prepare::bind(&name, p, &args).ok()),
                _ => None,
            };
            let query = bound.as_deref().unwrap_or(query);
            // A temporary table is described under its real name, as it runs.
            let temp_rewritten = temp_tables::rewrite(&state.temp_tables, query);
            describe_for_wire(database, temp_rewritten.as_deref().unwrap_or(query))
                .await?
                .map(|(fields, is_select)| (statement_intern::fields(&fields), is_select))
        }
    };

    if let Some((fields, true)) = &description {
        if let Some(info) = state.statements.get_mut(stmt_name) {
            if query.len() <= DESCRIBE_CACHE_MAX_TEXT
                && !info
                    .describe_cache
                    .iter()
                    .any(|e| e.answers(kind, generation, cache_text))
            {
                info.describe_cache.retain(|e| e.kind != kind);
                info.describe_cache.push(DescribeCacheEntry {
                    kind,
                    generation,
                    text: cache_text.map(Box::from),
                    fields: fields.clone(),
                });
            }
        }
    }
    Ok(description)
}

/// A `SELECT` over a join ending in `FOR UPDATE | FOR NO KEY UPDATE | FOR
/// SHARE [OF a, …] [NOWAIT]`: the single-table statements that lock each
/// named relation's rows the join reads (by its one-column primary key),
/// and the join without the clause. `None` for anything else, a `SKIP
/// LOCKED` among it (the join would still read the rows a lock skipped), a
/// locked relation with no single-column key, or one the FROM does not
/// name.
fn join_lock_split(database: &Database, stmt: &str) -> Option<(Vec<String>, String)> {
    top_level_join_lock_split(database, stmt).or_else(|| derived_lock_split(database, stmt))
}

/// `SELECT … FROM (SELECT … FOR UPDATE [OF x]) d …` (TypeORM's pessimistic
/// lock with relations, n8n at every start): the derived table's locks are
/// taken first, as its own statement would take them, and the query runs
/// with the derived table's clause gone. `None` when no derived table in
/// the FROM carries a locking clause, or one cannot be split.
fn derived_lock_split(database: &Database, stmt: &str) -> Option<(Vec<String>, String)> {
    use crate::core::rql::join::find_keyword;
    let trimmed = stmt.trim().trim_end_matches(';').trim_end();
    if !trimmed.get(..6).is_some_and(|w| w.eq_ignore_ascii_case("SELECT")) || find_keyword(trimmed, "FOR", 0).is_some() {
        return None;
    }
    let bytes = trimmed.as_bytes();
    let mut locks = Vec::new();
    let mut out = String::with_capacity(trimmed.len());
    let mut copied = 0;
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if bytes[i] != b'(' {
            i += 1;
            continue;
        }
        let close = crate::core::sql_scan::matching_close(trimmed, i)?;
        let inner = trimmed[i + 1..close].trim();
        let before = trimmed[..i].trim_end().to_ascii_uppercase();
        let derived = before.ends_with("FROM") || before.ends_with("JOIN") || before.ends_with(',');
        if derived
            && inner.get(..6).is_some_and(|w| w.eq_ignore_ascii_case("SELECT"))
            && let Some(for_at) = find_keyword(inner, "FOR", 0)
        {
            let plain = inner[..for_at].trim_end();
            if crate::core::rql::join::statement_has_join(inner) {
                let (inner_locks, inner_plain) = top_level_join_lock_split(database, inner)?;
                locks.extend(inner_locks);
                out.push_str(&trimmed[copied..i + 1]);
                out.push_str(&inner_plain);
            } else if inner[for_at..].to_ascii_uppercase().contains("SKIP") {
                // One table, `SKIP LOCKED`: the rows the lock took are the
                // rows the derived table holds. Read again without the
                // clause, it held the skipped rows too: a job queue claimed
                // through `FROM (SELECT … FOR UPDATE SKIP LOCKED) s` handed
                // a row another worker held to this one (PG 18: 3, here
                // 2,3). So the locking statement reads the keys, and the
                // derived table is narrowed to them ([`with_locked_keys`]).
                let (lock, narrowed) = skip_locked_by_key(database, inner, plain, locks.len())?;
                locks.push(lock);
                out.push_str(&trimmed[copied..i + 1]);
                out.push_str(&narrowed);
            } else {
                // One table: its own statement locks its rows.
                locks.push(inner.to_string());
                out.push_str(&trimmed[copied..i + 1]);
                out.push_str(plain);
            }
            out.push(')');
            copied = close + 1;
        }
        i += 1;
    }
    if locks.is_empty() {
        return None;
    }
    out.push_str(&trimmed[copied..]);
    Some((locks, out))
}

/// Where the keys the `n`th lock statement took go in the split text.
fn locked_keys_mark(n: usize) -> String {
    format!("\u{1}locked_keys_{n}\u{1}")
}

/// A one-table `SELECT … FOR … SKIP LOCKED` as a derived table: the
/// statement that locks its rows and returns their keys (the inner's select
/// list replaced by its one-column primary key), and the inner without the
/// clause, narrowed to `key IN (<mark>)`. `None` without such a key.
fn skip_locked_by_key(database: &Database, inner: &str, plain: &str, n: usize) -> Option<(String, String)> {
    use crate::core::rql::join::find_keyword;
    let from_at = find_keyword(plain, "FROM", 0)?;
    let from_text = &plain[from_at + 4..];
    const AFTER: [&str; 6] = ["WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET"];
    let source_end = AFTER.iter().filter_map(|k| find_keyword(from_text, k, 0)).min().unwrap_or(from_text.len());
    let relations = crate::core::rql::join::parse_from_clause(from_text[..source_end].trim()).ok()?;
    let [relation] = relations.as_slice() else { return None };
    let view = database.schema_view(&relation.table)?;
    let key = crate::core::rql::unique_key::primary_key_of_named(view.schema(), &relation.table)?;
    let [column] = key.columns.as_slice() else { return None };
    let key_ref = format!("{}.{}", relation.label, crate::core::rql::ctas::quote_ident(column));
    let inner_from = find_keyword(inner, "FROM", 0)?;
    let lock = format!("SELECT {key_ref} {}", &inner[inner_from..]);
    // `key IN (…)` joins the WHERE (its conditions grouped), or is the WHERE.
    let tail_at = from_at + 4 + AFTER[1..].iter().filter_map(|k| find_keyword(from_text, k, 0)).min().unwrap_or(from_text.len());
    let condition = format!("{key_ref} IN ({})", locked_keys_mark(n));
    let narrowed = match find_keyword(from_text, "WHERE", 0) {
        Some(w) if from_at + 4 + w < tail_at => {
            let where_body = from_at + 4 + w + 5;
            format!(
                "{} ({}) AND {condition} {}",
                &plain[..where_body],
                plain[where_body..tail_at].trim(),
                &plain[tail_at..]
            )
        }
        _ => format!("{} WHERE {condition} {}", plain[..tail_at].trim_end(), &plain[tail_at..]),
    };
    Some((lock, narrowed))
}

/// The split text with the keys each `SKIP LOCKED` lock statement took
/// (`keys[n]`, literals) in place of its mark; a lock that took none
/// matches nothing (`IN (NULL)`). With no keys at all (describing), every
/// mark is `NULL`.
fn with_locked_keys(plain: &str, keys: &[Option<Vec<String>>]) -> String {
    let mut out = plain.to_string();
    let mut n = 0;
    while out.contains(&locked_keys_mark(n)) {
        let list = match keys.get(n).and_then(|k| k.as_ref()) {
            Some(k) if !k.is_empty() => k.join(", "),
            _ => "NULL".to_string(),
        };
        out = out.replace(&locked_keys_mark(n), &list);
        n += 1;
    }
    out
}

fn top_level_join_lock_split(database: &Database, stmt: &str) -> Option<(Vec<String>, String)> {
    use crate::core::rql::join::find_keyword;
    let trimmed = stmt.trim().trim_end_matches(';').trim_end();
    if !trimmed.get(..6).is_some_and(|w| w.eq_ignore_ascii_case("SELECT"))
        || !crate::core::rql::join::statement_has_join(trimmed)
    {
        return None;
    }
    let for_at = find_keyword(trimmed, "FOR", 0)?;
    let tail = trimmed[for_at + 3..].trim();
    let upper = tail.to_ascii_uppercase();
    let (strength, rest) = ["NO KEY UPDATE", "UPDATE", "KEY SHARE", "SHARE"]
        .iter()
        .find(|s| upper.starts_with(*s))
        .map(|s| (*s, upper[s.len()..].trim().to_string()))?;
    if rest.contains("SKIP") {
        return None;
    }
    let nowait = rest.ends_with("NOWAIT");
    let of_list = rest.strip_prefix("OF").map(|r| r.trim_end_matches("NOWAIT").trim().to_string());
    let body = trimmed[..for_at].trim_end();
    let from_at = find_keyword(body, "FROM", 0)?;
    let from_text = &body[from_at + 4..];
    let source_end = ["WHERE", "GROUP", "ORDER", "LIMIT", "OFFSET", "HAVING"]
        .iter()
        .filter_map(|k| find_keyword(from_text, k, 0))
        .min()
        .unwrap_or(from_text.len());
    let relations = crate::core::rql::join::parse_from_clause(from_text[..source_end].trim()).ok()?;
    // The query's rows without its sort or limit: which rows it reads.
    let reads_end = ["ORDER", "LIMIT", "OFFSET"].iter().filter_map(|k| find_keyword(from_text, k, 0)).min().unwrap_or(from_text.len());
    let reads = &from_text[..reads_end];
    let wanted: Vec<String> = match &of_list {
        Some(list) => list.split(',').map(|a| a.trim().trim_matches('"').to_ascii_lowercase()).filter(|a| !a.is_empty()).collect(),
        None => relations.iter().map(|r| r.label.to_ascii_lowercase()).collect(),
    };
    let mut locks = Vec::new();
    let named = of_list.is_some();
    for alias in wanted {
        let relation = relations.iter().find(|r| r.label.eq_ignore_ascii_case(&alias))?;
        let view = database.schema_view(&relation.table)?;
        // A bare `FOR UPDATE` locks every relation of the join; one with no
        // key to name its rows by is passed over (named in an OF list it
        // still refuses).
        let Some(key) = crate::core::rql::unique_key::primary_key_of_named(view.schema(), &relation.table) else {
            if named {
                return None;
            }
            continue;
        };
        let [column] = key.columns.as_slice() else {
            if named {
                return None;
            }
            continue;
        };
        let column = crate::core::rql::ctas::quote_ident(column);
        locks.push(format!(
            "SELECT 1 FROM {table} WHERE {column} IN (SELECT {label}.{column} FROM {reads}) FOR {strength}{wait}",
            table = crate::core::rql::ctas::quote_ident(&relation.table),
            label = relation.label,
            reads = reads.trim(),
            wait = if nowait { " NOWAIT" } else { "" },
        ));
    }
    Some((locks, body.to_string()))
}

/// The SQL Server and MySQL front ends' explicit case-sensitive collations
/// (`COLLATE rdb_binary` for `_BIN2` / `utf8mb4_bin` / `BINARY`, `COLLATE
/// rdb_cs` for `_CS_AS` / `_as_cs`) outside the `WHERE` conditions that
/// `collate_rewrite` answers by the bytes:
///
/// - a plain select-list item of a query with no `DISTINCT` or `GROUP BY`
///   projects the same value under any collation: the clause is dropped;
/// - in a `GROUP BY`, an `ORDER BY`, an aggregate (`COUNT(DISTINCT …)`,
///   `MIN`), a join's `ON`, a derived table's list or a `DISTINCT` one, a
///   dictionary `_CS_AS` order is refused (nothing here sorts by it), and a
///   binary one is refused over a statement reading a case-insensitive
///   column (where it was ignored: `COUNT(DISTINCT v COLLATE …_CS_AS)`
///   counted 4 of 7, `ORDER BY v COLLATE _BIN2` sorted without case) and
///   dropped elsewhere, where the bytes already decide.
fn explicit_collations(database: &Database, sql: &str) -> Result<Option<String>, String> {
    use crate::core::rql::collation::{BINARY_NAME, CASE_SENSITIVE_NAME};
    if !crate::core::sql_scan::contains_ignore_ascii_case(sql, b"COLLATE rdb_") {
        return Ok(None);
    }
    let bytes = sql.as_bytes();
    let word_at = |at: usize, w: &str| {
        sql.get(at..at + w.len()).is_some_and(|x| x.eq_ignore_ascii_case(w))
            && (at == 0 || !(bytes[at - 1].is_ascii_alphanumeric() || bytes[at - 1] == b'_'))
            && !bytes.get(at + w.len()).is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_')
    };
    let case_insensitive = crate::core::rql::row_version::relations_named(sql).iter().any(|t| {
        database.schema_view(t).is_some_and(|v| {
            let fields = &v.schema().fields;
            fields.iter().any(|f| !f.is_deleted && !crate::core::rql::collation::of(&f.name, fields).is_binary())
        })
    });
    // A window's `OVER (…)` sorts and partitions under it as an aggregate
    // compares under it: never a plain projection.
    const AGGREGATES: &[&str] = &["MIN", "MAX", "COUNT", "SUM", "AVG", "STRING_AGG", "ARRAY_AGG", "GROUP_CONCAT", "OVER"];
    // A view's column keeps what its definition says: its COLLATE is no
    // projection to drop (the comparisons over the view would then run
    // without it).
    // So does a table a query makes (`CREATE TABLE t AS SELECT`, the SQL
    // Server front end's `SELECT … INTO t`): its column would be made with
    // the default collation, and compared without case after.
    let defines_a_view = {
        let head = sql.trim_start().to_ascii_uppercase();
        head.starts_with("CREATE")
            && (crate::core::rql::join::find_keyword(&head, "VIEW", 0).is_some_and(|v| v < 40)
                || crate::core::rql::join::find_keyword(&head, "AS", 0).is_some_and(|a| head[a + 2..].trim_start().starts_with("SELECT")))
    };
    const CLAUSES: &[&str] = &["SELECT", "FROM", "WHERE", "ON", "GROUP", "HAVING", "ORDER", "SET", "RETURNING", "USING", "JOIN"];
    let mut out = String::with_capacity(sql.len());
    let mut copied = 0usize;
    // Open parentheses: where each opened, and the word before it.
    let mut stack: Vec<(usize, Option<String>)> = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        match bytes[i] {
            b'(' => {
                let before = sql[..i].trim_end();
                let start = before.rfind(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).map_or(0, |k| k + 1);
                let word = (start < before.len()).then(|| before[start..].to_ascii_uppercase());
                stack.push((i, word));
                i += 1;
                continue;
            }
            b')' => {
                stack.pop();
                i += 1;
                continue;
            }
            _ => {}
        }
        if !word_at(i, "COLLATE") {
            i += 1;
            continue;
        }
        let rest = &sql[i + 7..];
        let name_at = i + 7 + (rest.len() - rest.trim_start().len());
        let marker = [BINARY_NAME, CASE_SENSITIVE_NAME].into_iter().find(|m| word_at(name_at, m));
        let Some(marker) = marker else {
            i += 7;
            continue;
        };
        let end = name_at + marker.len();
        // The query this sits in: the innermost `(` that opens a SELECT, or
        // the statement; an aggregate call between it and here.
        let mut scope = 0usize;
        let mut in_aggregate = false;
        for (open, word) in stack.iter().rev() {
            if sql[open + 1..].trim_start().get(..6).is_some_and(|w| w.eq_ignore_ascii_case("SELECT")) {
                scope = open + 1;
                break;
            }
            if word.as_deref().is_some_and(|w| AGGREGATES.contains(&w)) {
                in_aggregate = true;
            }
        }
        let scope_depth = stack.iter().filter(|(open, _)| *open < scope).count();
        // The clause: the last clause word at the scope's own depth.
        let mut clause = "";
        let mut distinct = false;
        let mut grouped = false;
        let mut depth = scope_depth;
        let mut k = scope;
        let scope_end = {
            // The scope's closing parenthesis (or the end).
            let mut d = 0i32;
            let mut j = scope;
            let mut close = bytes.len();
            while j < bytes.len() {
                if let Some(e) = crate::core::sql_scan::skip_quoted(bytes, j) {
                    j = e.max(j + 1);
                    continue;
                }
                match bytes[j] {
                    b'(' => d += 1,
                    b')' => {
                        if d == 0 && scope > 0 {
                            close = j;
                            break;
                        }
                        d -= 1;
                    }
                    _ => {}
                }
                j += 1;
            }
            close
        };
        while k < scope_end {
            if let Some(e) = crate::core::sql_scan::skip_quoted(bytes, k) {
                k = e.max(k + 1);
                continue;
            }
            match bytes[k] {
                b'(' => depth += 1,
                b')' => depth = depth.saturating_sub(1),
                _ => {
                    if depth == scope_depth {
                        if let Some(w) = CLAUSES.iter().find(|w| word_at(k, w)) {
                            if k < i {
                                clause = w;
                            }
                            if *w == "GROUP" {
                                grouped = true;
                            }
                            if *w == "SELECT" {
                                let after = &sql[k + 6..];
                                if word_at(k + 6 + (after.len() - after.trim_start().len()), "DISTINCT") {
                                    distinct = true;
                                }
                            }
                        }
                    }
                }
            }
            k += 1;
        }
        // On a bare projected item (`v COLLATE x AS g`, `v COLLATE x,`):
        // the same value under any collation. Inside an expression (`CASE
        // WHEN v COLLATE x < 'B'`) it decides a comparison.
        let projects_a_column = {
            let after = sql[end..].trim_start();
            let next_ends_item = after.is_empty()
                || after.starts_with(',')
                || after.starts_with(')')
                || ["AS ", "FROM "].iter().any(|w| after.get(..w.len()).is_some_and(|x| x.eq_ignore_ascii_case(w)));
            let before = sql[..i].trim_end();
            let item_start = before
                .rfind(|c: char| c == ',' || c == '(')
                .map_or_else(|| before.rfind(char::is_whitespace).map_or(0, |p| p + 1), |p| p + 1);
            let operand = before[item_start..].trim();
            let operand = operand
                .get(..8)
                .filter(|w| w.eq_ignore_ascii_case("DISTINCT"))
                .map_or(operand, |_| operand[8..].trim());
            let operand = operand.strip_prefix("SELECT").map_or(operand, str::trim);
            // Not inside a call's parentheses (`GREATEST(v COLLATE x, 'B')`,
            // MySQL's STRCMP as its CASE): those compare under it.
            let nested = stack.iter().any(|(open, _)| *open >= scope);
            next_ends_item && !nested && crate::core::rql::window_join::is_bare_reference(operand.trim_matches('"'))
        };
        let drop_it = match clause {
            // `collate_rewrite` answers it over a case-insensitive column;
            // over others the bytes already decide, and it goes.
            "WHERE" if case_insensitive => None,
            "WHERE" => Some(true),
            "SELECT" if !in_aggregate && !distinct && !grouped && scope == 0 && projects_a_column && !defines_a_view => Some(true),
            _ if marker == CASE_SENSITIVE_NAME => Some(false),
            _ if case_insensitive => Some(false),
            _ => Some(true),
        };
        match drop_it {
            None => {}
            Some(true) => {
                out.push_str(&sql[copied..i]);
                copied = end;
            }
            Some(false) => {
                let place = if in_aggregate { "an aggregate".to_string() } else { format!("a {clause} clause") };
                return Err(if marker == CASE_SENSITIVE_NAME {
                    format!(
                        "a case-sensitive dictionary collation (…_CS_AS, …_as_cs) in {place} is not supported yet; \
                         it applies only in a WHERE equality"
                    )
                } else {
                    format!(
                        "an explicit binary COLLATE in {place} over a case-insensitive column is not supported yet; \
                         it applies only in a WHERE condition"
                    )
                });
            }
        }
        i = end;
    }
    if copied == 0 {
        return Ok(None);
    }
    out.push_str(&sql[copied..]);
    Ok(Some(out))
}

/// `sql` with each relation position (after `FROM`, `JOIN`, or a `FROM`
/// list's comma) naming `name` written as `scratch`, `name` kept as its
/// alias where it had none.
fn relation_named_as(sql: &str, name: &str, scratch: &str) -> String {
    let bytes = sql.as_bytes();
    let word_at = |at: usize, w: &str| {
        sql.get(at..at + w.len()).is_some_and(|x| x.eq_ignore_ascii_case(w))
            && (at == 0 || !(bytes[at - 1].is_ascii_alphanumeric() || bytes[at - 1] == b'_'))
            && !bytes.get(at + w.len()).is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_')
    };
    const NOT_ALIAS: &[&str] = &[
        "WHERE", "JOIN", "LEFT", "RIGHT", "INNER", "FULL", "CROSS", "ON", "GROUP", "ORDER", "LIMIT", "HAVING", "UNION",
        "INTERSECT", "EXCEPT", "OFFSET", "FOR", "WINDOW", "USING", "NATURAL",
    ];
    let mut out = String::with_capacity(sql.len() + 32);
    let mut copied = 0usize;
    let mut in_from = false;
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            if bytes[i] != b'"' {
                i = end.max(i + 1);
                continue;
            }
        }
        let after_keyword = ["FROM", "JOIN"].iter().find(|k| word_at(i, k)).map(|k| i + k.len());
        let after_comma = (in_from && bytes[i] == b',').then_some(i + 1);
        if let Some(next) = after_keyword.or(after_comma) {
            if after_keyword.is_some() {
                in_from = true;
            }
            let at = next + (sql[next..].len() - sql[next..].trim_start().len());
            let quoted = sql[at..].starts_with('"');
            let len = if quoted {
                crate::core::sql_scan::quoted_end(bytes, at, b'"') - at
            } else {
                sql[at..].find(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).unwrap_or(sql.len() - at)
            };
            let written = crate::core::sql_scan::bare_name(&sql[at..at + len]);
            if len > 0 && written.eq_ignore_ascii_case(name) && !sql[at + len..].starts_with('.') {
                // Aliased already (`t2 x`, `t2 AS x`): the name alone goes.
                let rest = sql[at + len..].trim_start();
                let next_word: String = rest.chars().take_while(|c| c.is_ascii_alphanumeric() || *c == '_').collect();
                let aliased = !next_word.is_empty() && !NOT_ALIAS.iter().any(|w| w.eq_ignore_ascii_case(&next_word));
                out.push_str(&sql[copied..at]);
                if aliased {
                    out.push_str(scratch);
                } else {
                    out.push_str(&format!("{scratch} {}", &sql[at..at + len]));
                }
                copied = at + len;
                i = at + len;
                continue;
            }
            i = next;
            continue;
        }
        if matches!(bytes[i], b'(' | b')') || ["WHERE", "GROUP", "ORDER", "ON", "LIMIT", "HAVING"].iter().any(|k| word_at(i, k)) {
            in_from = false;
        }
        i += 1;
    }
    out.push_str(&sql[copied..]);
    out
}

/// `query`, a `WITH` with at least one data-modifying CTE, with each such
/// body as `SELECT <its RETURNING list> FROM <its table> WHERE false` (one
/// with no `RETURNING`, which nothing can read, as `SELECT 1 WHERE false`).
/// `None` for any other statement.
fn dml_ctes_as_reads(query: &str) -> Option<String> {
    use crate::core::rql::join::find_keyword;
    // `RETURNING (xmax = 0)` read as it runs, before its INSERT is a SELECT.
    let xmax = crate::core::sql_scan::upsert_xmax(query);
    let query = xmax.as_deref().unwrap_or(query);
    let (defs, outer) = crate::core::rql::cte::split_with(query.trim()).ok()??;
    let mut changed = false;
    let mut parts = Vec::with_capacity(defs.len());
    for def in &defs {
        let body = def.body.trim();
        let head = body.get(..6).unwrap_or("").to_ascii_uppercase();
        let read = if matches!(head.as_str(), "INSERT" | "UPDATE" | "DELETE") {
            changed = true;
            let words: Vec<&str> = body.split_whitespace().collect();
            let is = |i: usize, w: &str| words.get(i).is_some_and(|x| x.eq_ignore_ascii_case(w));
            // The table and an alias: `DELETE FROM t [AS] a`, `UPDATE t [AS]
            // a SET`, `INSERT INTO t [AS a] …`.
            let at = if head == "UPDATE" { 1 } else { 2 };
            let table = words.get(at).map(|t| t.split('(').next().unwrap_or(t).to_string()).unwrap_or_default();
            let next = at + 1;
            let alias = if is(next, "AS") {
                words.get(next + 1).map(|a| a.split('(').next().unwrap_or(a).to_string())
            } else if head != "INSERT"
                && words.get(next).is_some_and(|w| {
                    !["SET", "WHERE", "USING", "RETURNING"].iter().any(|k| w.eq_ignore_ascii_case(k))
                })
            {
                words.get(next).map(|a| a.to_string())
            } else {
                None
            };
            match find_keyword(body, "RETURNING", 0) {
                Some(r) if !table.is_empty() => format!(
                    "SELECT {} FROM {}{} WHERE false",
                    body[r + "RETURNING".len()..].trim(),
                    table,
                    alias.map(|a| format!(" {a}")).unwrap_or_default()
                ),
                _ => "SELECT 1 WHERE false".to_string(),
            }
        } else {
            body.to_string()
        };
        let columns = def.columns.as_ref().map(|c| format!(" ({})", c.join(", "))).unwrap_or_default();
        parts.push(format!("{}{} AS ({})", def.name, columns, read));
    }
    changed.then(|| format!("WITH {} {}", parts.join(", "), outer))
}

/// Describes `query` the way a `Describe` message must: with its unbound
/// placeholders replaced by a stand-in that parses.
///
/// Returns what `describe_query` does — `None` when nothing could be
/// described, `Some((fields, false))` for a statement that returns no rows.
async fn describe_for_wire(
    database: &Arc<Database>,
    query: &str,
) -> io::Result<Option<(Vec<(String, DbType)>, bool)>> {
    // A `WITH` whose CTEs write (`batch AS (DELETE … RETURNING …)`, `upsert
    // AS (INSERT … ON CONFLICT … RETURNING …)`) is described with each such
    // body as the read of its `RETURNING` list it stands for: the outer
    // statement reads relations that exist only once those run, and it was
    // described as returning nothing while its rows came anyway (node-pg:
    // "Cannot read properties of undefined (reading 'name')", n8n's
    // statistics flush and scheduler).
    // A join's row lock, as the statement runs it: the join without the
    // clause (`join_lock_split`).
    if let Some((_, plain)) = join_lock_split(database, query) {
        return Box::pin(describe_for_wire(database, &with_locked_keys(&plain, &[]))).await;
    }
    // A derived table joined by a comma, as it runs (a CROSS JOIN,
    // `subquery::comma_derived_tables`). Undescribed, a prepared one sent
    // its rows without a RowDescription, and MySQL clients read none
    // (Grafana's dashboard-version cleanup deleted nothing).
    if let Some(joined) = crate::core::rql::subquery::comma_derived_tables(query) {
        return Box::pin(describe_for_wire(database, &joined)).await;
    }
    // `xmin` (`rql::row_version`), as the statement will run.
    if crate::core::rql::row_version::mentions_xmin(query) {
        if crate::core::rql::row_version::ensure(database, query).await.is_ok()
            && let Some(read) = crate::core::rql::row_version::rewrite_reads(database, query)
        {
            return Box::pin(describe_for_wire(database, &read)).await;
        }
    }
    // `ctid IN (SELECT ctid …)` (`rql::row_address`), as the statement will run.
    if let Some(keyed) = crate::core::rql::row_address::rewrite(database, query) {
        return Box::pin(describe_for_wire(database, &keyed)).await;
    }
    if let Some(stand_in) = dml_ctes_as_reads(query) {
        if let Some(described) = Box::pin(describe_for_wire(database, &stand_in)).await?
            && described.1
        {
            return Ok(Some(described));
        }
    }
    // A statement describe has no bound values to inline, so its placeholders
    // are replaced with a stand-in that parses. See `substitute_placeholders`.
    if has_placeholder(query) {
        for stand_in in ["NULL", "1", "'1'"] {
            let candidate = substitute_placeholders(query, stand_in);
            let described = describe_query(database, &candidate).await?;
            // The answer for the stand-in that worked is the answer: it used
            // to be thrown away and the same text described a second time.
            if described.as_ref().is_some_and(|(_, is_select)| *is_select) {
                return Ok(described);
            }
        }
        // A statement that returns no rows is *correctly* described as
        // returning none — an `UPDATE` or `DELETE` without `RETURNING` is not a
        // fault, and warning about those buried the real cases in noise.
        // A `WITH` prefix says nothing about whether rows come back: the CTEs
        // feed a statement that may equally be a `DELETE … USING`, which
        // returns none without a `RETURNING`. Judged on what the CTEs
        // introduce, so a data-modifying statement wrapped in a `WITH` is not
        // reported as an undescribable query once a second by a poller that is
        // working correctly. Noise here is not free — it is what buries the
        // cases that are real faults.
        let effective = match crate::core::rql::cte::split_with(query.trim()) {
            Ok(Some((_, outer))) => outer,
            _ => query.trim().to_string(),
        };
        let upper = effective.trim_start().to_ascii_uppercase();
        let expects_rows = upper.starts_with("SELECT")
            || upper.starts_with("WITH")
            || crate::core::rql::lexer_ir::returning_split(&effective).is_some();
        if expects_rows {
            // Named rather than silently answered with `NoData`: a driver that
            // caches a statement's column list caches *no columns*, and every
            // later read of it comes back with the right values under no
            // resolvable names. That reaches the application as a row whose
            // every field is null, naming nothing.
            log::warn!(
                "Could not describe the columns of a prepared statement; \
                 the client will see it as returning none: {}",
                crate::core::redact::for_log(query.trim())
            );
        }
    }
    describe_query(database, query).await
}

async fn handle_execute<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    payload: &[u8],
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // Execute payload: cstring portal, i32 max_rows
    let (portal, i) = read_cstring_owned(payload, 0)?;
    let (max_rows, _) = read_i32_be_from(payload, i)?;

    // A portal an earlier Execute suspended resumes where it stopped; the
    // statement is not run again. One it already ran to the end answers with
    // an empty `CommandComplete`.
    if let Some(mut pending) = state
        .portals
        .get_mut(&portal)
        .and_then(|info| info.suspended.take())
    {
        let next = if pending.at == usize::MAX {
            stream.write_all(&pending.bytes).await?;
            pending
        } else if send_result_window(stream, &mut pending, max_rows).await? {
            pending
        } else {
            Box::new(SuspendedResult::exhausted(&pending.bytes))
        };
        if let Some(info) = state.portals.get_mut(&portal) {
            info.suspended = Some(next);
        }
        return Ok(());
    }

    // An unknown portal is refused, never substituted: the fallback used to
    // be the unnamed statement with no parameters, so an Execute naming a
    // portal that had been closed ran a different statement and reported its
    // result under this one's name.
    let Some(info) = state.portals.get(&portal) else {
        return fail_statement(
            state,
            stream,
            "34000",
            &format!("portal \"{}\" does not exist", portal),
        )
        .await;
    };
    // The values and the text are shared handles, not copies: the shape check
    // below needs `state` mutably, so neither can stay borrowed from it, and
    // copying every bound value per Execute was what that used to cost.
    let (stmt_name, result_formats, params) = (
        info.stmt_name.clone(),
        info.result_formats.clone(),
        info.params.clone(),
    );

    // The text, and what the client was told it returns with the mode that
    // answers a change, in one lookup.
    let (sql, mut told): (StdArc<str>, Option<(ShapeChangeMode, ToldShape)>) = match state.statements.get(&stmt_name) {
        Some(info) => (
            info.sql.clone(),
            info.described.clone().map(|t| (state.shape_change.resolved_for(info), t)),
        ),
        None => (StdArc::from(""), None),
    };
    let query: &str = &sql;

    if query.trim().is_empty() {
        state.error_in_batch = true;
        send_error_response(stream, "26000", "prepared statement does not exist").await?;
        return Ok(());
    }

    // What the client was told this statement returns, by its last
    // `Describe`. Whether the result still has that shape is decided after
    // the result is built, where it is sent (`reconcile_shape`; findings L7,
    // L13): a schema generation read here, before the statement waits for
    // its locks, would let a DDL that swaps the table while it waits put
    // rows of the new shape under the old description.
    // `rdb.shape_change = error` refuses as PostgreSQL does, before the
    // statement runs, when the shape already moved: a write is then never
    // applied only to be reported as failed. Bind refused already when the
    // move came before it; this catches one between Bind and Execute. The
    // check after the build stays, for a change landing while the statement
    // waits for its locks.
    if matches!(told, Some((ShapeChangeMode::Error, _))) {
        if stale_in_error_mode(database, state, &stmt_name, &params).await? {
            state.note_shape_refused(&stmt_name);
            return fail_statement(state, stream, "0A000", CACHED_PLAN_CHANGED).await;
        }
        // Found still good at a later epoch, the told epoch moved: read it
        // again.
        let mode = ShapeChangeMode::Error;
        told = state.statements.get(&stmt_name).and_then(|info| info.described.clone()).map(|t| (mode, t));
    }
    let check = told.map(|(mode, told)| {
        StdArc::new(ShapeCheck {
            database: database.clone(),
            stmt_name: stmt_name.clone(),
            sql: sql.clone(),
            bound: if told.kind == b'P' { params.clone() } else { StdArc::from(Vec::new()) },
            mode,
            in_block: state.transaction.is_some(),
            told,
            still_good_at: std::sync::Mutex::new(None),
        })
    });

    // The engine only parses whole statements, so the bound values are folded
    // back into the SQL text as properly quoted literals.
    // A large value a plain write only stores stays out of the text
    // (`large_values`), until this returns.
    let large = match large_values::any(&params) {
        true => Box::pin(large_values::set_aside(database, state, query, &params)).await,
        false => None,
    };
    let (inlined, _held, params) = match large {
        Some((text, held, stand_ins)) => (Ok(text), held, stand_ins),
        None => (inline_params(query, &params), Vec::new(), params),
    };
    let query = match inlined {
        Ok(q) => q,
        Err(e) => {
            state.error_in_batch = true;
            send_error_response(stream, "08P01", &e).await?;
            return Ok(());
        }
    };

    // No row limit — what nearly every client sends — runs straight to the
    // client as it always has. `COPY` is excluded too: it waits for the
    // client to answer what it sent, which a captured reply never reaches.
    let is_copy = query
        .trim_start()
        .get(..4)
        .is_some_and(|w| w.eq_ignore_ascii_case("COPY"));
    if max_rows <= 0 || is_copy {
        // A prepared `SELECT` may run from its cached parse, a fresh
        // description included: a client that never describes again gets one
        // on every execute, and would otherwise never run from it again.
        // The statement's untyped number-looking parameters, which its text
        // encoders store as sent (`value_codec::written_constant_text`).
        let untyped = crate::pg_params::untyped_number_texts(&params);
        let run = crate::core::value_codec::with_untyped_params(untyped, async {
            if !is_copy {
                // Each value as `inline_params` wrote it into `query`.
                let literals = params.iter().map(|p| crate::pg_params::param_literal(p).ok()).collect();
                execute_watched(database, state, stream, Watched::Named(&stmt_name), &query, literals, &result_formats, true).await
            } else {
                execute_recorded(database, state, stream, &query, &result_formats, true, None).await
            }
        });
        let result = with_shape_check(check.clone(), run).await;
        finish_shape_check(state, &stmt_name, check.as_deref());
        return result;
    }

    // A row limit: the statement runs exactly as above, into a buffer, and
    // the result is sent `max_rows` DataRows at a time. The engine builds the
    // whole result before sending any of it either way, so holding the encoded
    // rest costs what the rows already cost.
    let mut capture = CaptureWrites {
        inner: &mut *stream,
        out: Vec::new(),
    };
    let ran = with_shape_check(
        check.clone(),
        crate::core::value_codec::with_untyped_params(
            crate::pg_params::untyped_number_texts(&params),
            execute_recorded(database, state, &mut capture, &query, &result_formats, true, None),
        ),
    )
    .await;
    finish_shape_check(state, &stmt_name, check.as_deref());
    ran?;
    let mut result = SuspendedResult {
        bytes: capture.out,
        at: 0,
    };
    let next = if send_result_window(stream, &mut result, max_rows).await? {
        result
    } else {
        SuspendedResult::exhausted(&result.bytes)
    };
    if let Some(info) = state.portals.get_mut(&portal) {
        info.suspended = Some(Box::new(next));
    }
    Ok(())
}

/// PostgreSQL's message for a prepared statement whose result changed shape
/// (sqlstate 0A000), sent in `rdb.shape_change = error` mode.
const CACHED_PLAN_CHANGED: &str = "cached plan must not change result type";

/// The routine PostgreSQL names in that error's `R` field. pgjdbc decides
/// whether to re-prepare and retry by it, not by the sqlstate or the
/// message (`QueryExecutorBase.willHealViaReparse` compares the routine with
/// `RevalidateCachedQuery`), so without it pgjdbc reports the 0A000 to the
/// application and keeps the stale statement, failing every later use.
const CACHED_PLAN_ROUTINE: &str = "RevalidateCachedQuery";

/// In `rdb.shape_change = error` mode: whether `stmt_name`, bound with
/// `params`, would now be described with columns other than the ones its
/// last `Describe` told the client, so its Bind or Execute must answer
/// 0A000 before anything runs. A statement never described, or described at
/// the current shape epoch, is not stale; one found unchanged at a later
/// epoch moves its told epoch forward, so the next check skips.
async fn stale_in_error_mode(
    database: &Arc<Database>,
    state: &mut SessionState,
    stmt_name: &str,
    params: &[BoundParam],
) -> io::Result<bool> {
    let Some((told, sql)) = state
        .statements
        .get(stmt_name)
        .and_then(|info| info.described.clone().map(|t| (t, info.sql.clone())))
    else {
        return Ok(false);
    };
    let now = database.shape_epoch();
    if now == told.epoch {
        return Ok(false);
    }
    let generation = database
        .schema_generation
        .load(std::sync::atomic::Ordering::Acquire);
    let bound: &[BoundParam] = if told.kind == b'P' { params } else { &[] };
    // Boxed, as in `reconcile_with`: reached only once the epoch has moved,
    // and Bind and Execute both hold this future inline.
    let current = Box::pin(description_now(database, state, stmt_name, told.kind, &sql, bound, generation))
        .await?
        .filter(|(_, is_select)| *is_select)
        .map(|(fields, _)| fields);
    if current.as_deref() != Some(&*told.fields) {
        return Ok(true);
    }
    // Still the shape the client was told: good at `now` too.
    if let Some(d) = state.statements.get_mut(stmt_name).and_then(|i| i.described.as_mut()) {
        d.epoch = now;
    }
    Ok(false)
}

/// One `Execute`'s reconciliation of the shape its statement was described
/// with against the result it builds (`docs/persistent-indexes.md` §7, "The
/// client's shape changes only at Describe"; findings L7, L13; Q2, Q7).
///
/// Set for the statement's run by `handle_execute` when the client was told
/// a shape, and read where the rows are sent ([`reconcile_shape`]), after the
/// result is built and while the statement still holds its table locks. It
/// is never consulted for a statement run by the simple protocol, which
/// always sends its description.
struct ShapeCheck {
    database: Arc<Database>,
    stmt_name: String,
    /// The statement's text, placeholders and all, and the portal's values
    /// for a portal describe: how the client was told its shape, so the
    /// shape it could be told now is computed the same way.
    sql: StdArc<str>,
    bound: StdArc<[BoundParam]>,
    /// The session's mode resolved for this statement
    /// ([`ShapeChangeMode::resolved_for`]): never `Auto`.
    mode: ShapeChangeMode,
    /// The statement runs in a block, so an error it raises aborts the block
    /// and undoes what it wrote (R3).
    in_block: bool,
    told: ToldShape,
    /// Set when the result was found still to have the told shape at a later
    /// epoch: the client's description is good there too, and the executes
    /// after this one skip the comparison. Only the epoch moves; the columns
    /// stay exactly what a `Describe` sent.
    still_good_at: std::sync::Mutex<Option<u64>>,
}

/// What [`reconcile_shape`] decided for one result.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ShapeReply {
    /// The told shape is the result's: rows alone, as `Execute` sends them.
    Omit,
    /// A fresh `RowDescription`, the result's own columns, ahead of the rows.
    Describe,
    /// 0A000 `cached plan must not change result type`, no rows.
    Refuse,
}

tokio::task_local! {
    static SHAPE_CHECK: StdArc<ShapeCheck>;
}

/// Runs `fut` (one `Execute`'s statement) with `check` in scope.
///
/// Only a statement a `Describe` told a shape has a check, and only its run
/// is boxed into the task-local's scope. Without one (a client that never
/// describes, the common prepared path) `fut` runs as it is, inside the
/// caller's own future, with no allocation per `Execute` (slice B8b). Not an
/// `async fn`, so `fut` is stored once rather than once as an argument and
/// again where it is awaited.
fn with_shape_check<F: std::future::Future>(
    check: Option<StdArc<ShapeCheck>>,
    fut: F,
) -> impl std::future::Future<Output = F::Output> {
    match check {
        Some(check) => futures::future::Either::Left(SHAPE_CHECK.scope(check, Box::pin(fut))),
        None => futures::future::Either::Right(fut),
    }
}

/// After the run: a result found still to have the told shape at a later
/// epoch moves the told epoch there, so the next `Execute` skips. The told
/// columns never change here (Execute never updates the client's shape).
fn finish_shape_check(state: &mut SessionState, stmt_name: &str, check: Option<&ShapeCheck>) {
    let Some(check) = check else {
        return;
    };
    let Some(epoch) = check.still_good_at.lock().ok().and_then(|g| *g) else {
        return;
    };
    if let Some(told) = state.statements.get_mut(stmt_name).and_then(|i| i.described.as_mut()) {
        if told.kind == check.told.kind && StdArc::ptr_eq(&told.fields, &check.told.fields) && epoch > told.epoch {
            told.epoch = epoch;
        }
    }
}

/// Decides, after a result is built and before any of it is sent, whether an
/// `Execute`'s rows go out alone, behind a fresh `RowDescription`, or not at
/// all (finding L7: the decision moved here from before the run).
///
/// `omit` is the caller's default (an `Execute` sends no description). With
/// no [`ShapeCheck`] in scope, or none needed, that default stands. Otherwise:
/// - the database shape epoch is read **now**, after the build, with the
///   statement's table locks held, so a DDL that swapped a table while the
///   statement waited for its lock has already moved it (it moves after the
///   swap, before the DDL's lock is released). Unchanged since the
///   `Describe` means nothing changed what any table returns: no comparison;
/// - otherwise the told columns are compared, exactly (names and types),
///   with `built`, the columns the rows were built and will be encoded under
///   (the payload's own description: memory `describe-and-payload-share-one-
///   source`). Equal: rows alone;
/// - unequal, the shape the statement would be described with now is
///   computed the way the client was told it (`description_now`, under the
///   same locks). If that is still the told shape, the table did not change
///   what the client can see, and the difference is between the describe and
///   the payload paths themselves, as it was before any DDL: rows alone, as
///   they would have gone;
/// - a real change answers by the session's `rdb.shape_change`: the fresh
///   `RowDescription` (every time, until the client describes again), or
///   0A000 (see [`ShapeChangeMode::Error`] for the autocommit write).
async fn reconcile_shape(
    state: &mut SessionState,
    omit: bool,
    built: &[(String, DbType)],
    purpose_kind: PurposeKind,
) -> io::Result<ShapeReply> {
    if !omit {
        return Ok(ShapeReply::Describe);
    }
    let Ok(check) = SHAPE_CHECK.try_with(|c| c.clone()) else {
        return Ok(ShapeReply::Omit);
    };
    reconcile_with(state, &check, built, purpose_kind).await
}

async fn reconcile_with(
    state: &mut SessionState,
    check: &ShapeCheck,
    built: &[(String, DbType)],
    purpose_kind: PurposeKind,
) -> io::Result<ShapeReply> {
    let now = check.database.shape_epoch();
    if now == check.told.epoch {
        return Ok(ShapeReply::Omit);
    }
    let same = |fields: &[(String, DbType)]| {
        fields.len() == check.told.fields.len()
            && fields.iter().zip(check.told.fields.iter()).all(|((n, t), (tn, tt))| n == tn && t == tt)
    };
    let still_good = |check: &ShapeCheck| {
        if let Ok(mut g) = check.still_good_at.lock() {
            *g = Some(now);
        }
    };
    if same(built) {
        still_good(check);
        return Ok(ShapeReply::Omit);
    }
    let generation = check
        .database
        .schema_generation
        .load(std::sync::atomic::Ordering::Acquire);
    // Boxed: reached only when the shape epoch moved and the result no
    // longer has the columns the client was told, and held inline its future
    // (3.6 KB) is part of every statement's, copied whole at each layer that
    // moves one.
    let current = Box::pin(description_now(
        &check.database,
        state,
        &check.stmt_name,
        check.told.kind,
        &check.sql,
        &check.bound,
        generation,
    ))
    .await?
    .filter(|(_, is_select)| *is_select)
    .map(|(fields, _)| fields);
    if current.as_deref().is_some_and(|c| same(c)) {
        still_good(check);
        return Ok(ShapeReply::Omit);
    }
    Ok(match check.mode {
        ShapeChangeMode::RowDescription | ShapeChangeMode::Auto => ShapeReply::Describe,
        ShapeChangeMode::Error if check.in_block || matches!(purpose_kind, PurposeKind::QueryRows) => {
            state.note_shape_refused(&check.stmt_name);
            ShapeReply::Refuse
        }
        ShapeChangeMode::Error => ShapeReply::Describe,
    })
}

async fn handle_close<S>(state: &mut SessionState, stream: &mut S, payload: &[u8]) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    // Close payload: byte ('S'|'P'), cstring name
    if payload.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid Close payload",
        ));
    }
    let kind = payload[0];
    let (name, _) = read_cstring_owned(payload, 1)?;
    match kind {
        b'S' => {
            state.statements.remove(&name);
        }
        b'P' => {
            state.portals.remove(&name);
        }
        _ => {}
    }

    // CloseComplete
    send_message(stream, b'3', &[]).await
}

/// Replaces `$1`-style placeholders with a stand-in literal, for describing a
/// statement whose parameters are not bound yet.
///
/// A `Describe(statement)` arrives before any `Bind`, so the SQL still holds
/// its placeholders and does not parse — a placeholder is not a literal. The
/// describe then answered `NoData`, and a driver that caches the statement's
/// column list (sqlx does) cached *no columns*: every read came back with the
/// right values under no resolvable names, which sea-orm reports as a model
/// whose fields are all null.
///
/// What the parameters are does not affect which columns come back, so any
/// literal that parses will do. Several are tried because no single one fits
/// every position — `NULL` cannot be a `LIMIT`, a number cannot be compared
/// against a text column, and a string cannot be compared against a number.
///
/// Everything but a placeholder is copied as it stands, in runs. It used to
/// be pushed a byte at a time as `byte as char`, which re-encodes every byte
/// above 0x7F as a character of its own: `"tëst"` became `"tÃ«st"`, so a
/// statement naming a non-ASCII table or column described as nothing.
fn substitute_placeholders(sql: &str, stand_in: &str) -> String {
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let mut quote: Option<u8> = None;
    let mut copied = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        let c = bytes[i];
        match quote {
            Some(q) => {
                if c == q {
                    quote = None;
                }
                i += 1;
            }
            None => {
                if c == b'\'' || c == b'"' {
                    quote = Some(c);
                    i += 1;
                } else if c == b'$' && bytes.get(i + 1).is_some_and(|d| d.is_ascii_digit()) {
                    let mut j = i + 1;
                    while j < bytes.len() && bytes[j].is_ascii_digit() {
                        j += 1;
                    }
                    // `i` and `j` sit on ASCII bytes, so both are boundaries.
                    out.push_str(&sql[copied..i]);
                    // An array's place takes an array: `$1::text[]`, and the
                    // whole argument of `ANY`/`ALL`/`SOME`. With a scalar
                    // there, `… = ANY($1) GROUP BY …` and `unnest($1::int[])`
                    // described as nothing under every stand-in, and sqlx
                    // read the rows without column names.
                    let after = sql[j..].trim_start();
                    let array_cast = after.strip_prefix("::").is_some_and(|rest| {
                        let name_end = rest
                            .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == ' '))
                            .unwrap_or(rest.len());
                        rest[name_end..].starts_with("[]")
                    });
                    let before = sql[..i].trim_end();
                    let quantified = after.starts_with(')')
                        && before.strip_suffix('(').is_some_and(|head| {
                            let head = head.trim_end().to_ascii_uppercase();
                            ["ANY", "ALL", "SOME"].iter().any(|w| {
                                head.strip_suffix(w)
                                    .is_some_and(|h| !h.ends_with(|c: char| c.is_ascii_alphanumeric() || c == '_'))
                            })
                        });
                    out.push_str(if array_cast || quantified { "'{}'" } else { stand_in });
                    i = j;
                    copied = j;
                } else {
                    i += 1;
                }
            }
        }
    }
    out.push_str(&sql[copied..]);
    out
}

#[cfg(test)]
mod value_free_shape_tests {
    use super::{ValueFreeShape, value_free_shape};

    #[test]
    fn filter_only_placeholders_share_one_shape() {
        for sql in [
            "SELECT * FROM t WHERE id = $1",
            "select a, b from t join u on u.x = t.x where t.k = $1 and u.v > $2 order by a limit $3",
            "SELECT a FROM t WHERE s = 'no $1 here' AND id = $1",
            "SELECT a FROM t -- $1 in a comment\nWHERE id = $1",
            "SELECT a FROM t WHERE id = $1 FOR UPDATE",
            // Grouping parentheses in the filter, as a query builder writes.
            "SELECT a FROM t WHERE (s = $1) AND (id = $2) LIMIT 1",
            "SELECT a FROM t WHERE ((s = $1) AND (id = $2)) AND (v > $3)",
            "SELECT a FROM t WHERE NOT (s = $1) OR ( id = $2 )",
            // A plain list of the filter's values, in a group or out of one.
            "SELECT a FROM t WHERE id IN ($1, $2)",
            "SELECT a FROM t WHERE (id IN ($1, $2))",
            "SELECT a FROM t WHERE s = $1 AND id IN ($2,$3 , $4) ORDER BY id",
        ] {
            assert_eq!(value_free_shape(sql), Some(ValueFreeShape::SameShape), "{sql}");
        }
    }

    #[test]
    fn a_placeholder_that_can_reach_a_column_is_keyed_by_value() {
        for sql in [
            "SELECT $1 AS v FROM t",
            "SELECT a, $1 FROM t WHERE id = $2",
            "SELECT $1",
            "SELECT x FROM (SELECT $1 AS x) s",
            "SELECT (SELECT max(x) FROM u WHERE y = $1) FROM t",
            "SELECT a FROM t WHERE id = $1 UNION SELECT $2",
            "SELECT a FROM t WHERE id NOT IN ($1, $2)",
            "SELECT a FROM t WHERE id IN ($1, abs($2))",
            "SELECT a FROM t WHERE id IN ($1, x)",
            "SELECT a FROM t WHERE id IN (($1), $2)",
            "SELECT a FROM t WHERE id IN ($1 + 1, $2)",
            "SELECT a FROM t WHERE id IN (SELECT $1)",
            "SELECT * FROM generate_series(1, $1)",
            "WITH c AS (SELECT 1) SELECT * FROM c WHERE x = $1",
            "SELECT a FROM t WHERE b = $tag$x$tag$ AND id = $1",
            "SELECT a FROM t WHERE s = E'\\' , (' AND id = $1",
            // Parentheses that are not the filter's grouping.
            "SELECT a FROM t WHERE (id = $1) AND x IN (SELECT y FROM u)",
            "SELECT a FROM t WHERE (id = abs($1))",
            "SELECT a FROM t WHERE id = ($1)",
            "SELECT a FROM t JOIN u ON (u.x = $1) WHERE t.k = 1",
            "SELECT a FROM t WHERE k = 1 GROUP BY a HAVING (count(*) > $1)",
            "SELECT a FROM t WHERE k = 1 ORDER BY a LIMIT ($1)",
            "SELECT (a = $1) FROM t WHERE k = 1",
        ] {
            assert_eq!(value_free_shape(sql), None, "{sql}");
        }
    }

    #[test]
    fn writes_without_returning_have_no_rows() {
        assert_eq!(value_free_shape("INSERT INTO t (k, v) VALUES ($1, $2) ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v"), Some(ValueFreeShape::NoRows));
        assert_eq!(value_free_shape("update t set v = $1 where id = $2"), Some(ValueFreeShape::NoRows));
        assert_eq!(value_free_shape("DELETE FROM t WHERE id = $1"), Some(ValueFreeShape::NoRows));
        assert_eq!(value_free_shape("INSERT INTO t (v) VALUES ($1) RETURNING id"), None);
        assert_eq!(value_free_shape("UPDATE t SET v = $1 RETURNING v, $2"), None);
    }
}

#[cfg(test)]
mod substitute_placeholder_tests {
    #[test]
    fn non_ascii_text_survives_the_stand_in() {
        assert_eq!(
            super::substitute_placeholders(r#"SELECT "naïve" FROM "tëst" WHERE "日本" = $1 AND x = '€$2'"#, "NULL"),
            r#"SELECT "naïve" FROM "tëst" WHERE "日本" = NULL AND x = '€$2'"#
        );
        assert_eq!(super::substitute_placeholders("ü=$12,$1", "'1'"), "ü='1','1'");
    }
}

/// Whether the statement still carries an unbound placeholder.
/// Why a statement's `Describe` answer cannot depend on its bound values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ValueFreeShape {
    /// `INSERT`, `UPDATE` or `DELETE` without `RETURNING`: no columns, ever.
    NoRows,
    /// A plain `SELECT` whose placeholders all stand at the top level after
    /// its `FROM`: in the filter, join conditions, ordering or limit, never in
    /// the select list or a derived table. Its columns are the same for every
    /// binding.
    SameShape,
}

/// Whether one `Describe` answer serves every binding of `sql`, and why.
///
/// The portal describe is keyed by the text with its values inlined, since
/// `SELECT $1 AS v` is an integer column for one value and text for another.
/// A client that describes the portal on every execute, as libpq's
/// `PQsendQueryPrepared` does, then described again for every new value.
/// `None` keeps that keying; anything this cannot read, including any
/// placeholder inside parentheses, is `None`.
fn value_free_shape(sql: &str) -> Option<ValueFreeShape> {
    let bytes = sql.as_bytes();
    // An `E'…'` string escapes its quote with a backslash, which the scan
    // below would read as the string's end.
    if bytes.contains(&b'\\') {
        return None;
    }
    let mut depth = 0i32;
    let mut i = 0usize;
    // Top-level words in order, and whether every placeholder so far stood
    // at the top level after a top-level FROM.
    let mut first: Option<&str> = None;
    let mut seen_from = false;
    let mut placeholders_ok = true;
    let mut set_op = false;
    let mut returning = false;
    // Grouping parentheses of the top-level filter (`WHERE (a = $1) AND
    // (b = $2)`, as a query builder writes every conjunct): a placeholder in
    // one stands in the filter as surely as one outside, and reaches no
    // column. One entry per open parenthesis: whether it is such a group,
    // which is one opened in the filter directly after `WHERE`, `AND`, `OR`,
    // `NOT` or another group's opening. Anything else in parentheses (an
    // `IN` list, a call's arguments, a subquery) is not, as before.
    let mut groups: smallvec::SmallVec<[bool; 8]> = smallvec::SmallVec::new();
    let mut seen_where = false;
    let mut before = BeforeParen::Other;
    let mut grouped_placeholder = false;
    let mut nested_select = false;
    // Inside a list's parentheses; and whether the word before this one was
    // `NOT` (`NOT IN` is no list of values: a NULL in it decides the term).
    let mut in_list = false;
    let mut word_was_not = false;
    while i < bytes.len() {
        let c = bytes[i];
        if !c.is_ascii_whitespace() && !matches!(c, b'(' | b'_') && !c.is_ascii_alphabetic() {
            before = BeforeParen::Other;
            word_was_not = false;
            // Only values and the commas between them belong in a list.
            if in_list && !matches!(c, b'$' | b',' | b')') {
                placeholders_ok = false;
            }
        }
        match c {
            b'\'' | b'"' => {
                i += 1;
                while i < bytes.len() && bytes[i] != c {
                    i += 1;
                }
                i += 1;
            }
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                i += 2;
                while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                    i += 1;
                }
                i += 2;
            }
            // A dollar-quoted body is not read; nor is anything after one.
            b'$' if bytes.get(i + 1).is_some_and(|d| !d.is_ascii_digit()) => return None,
            b'$' => {
                let grouped = depth != 0 && groups.last() == Some(&true);
                if (depth != 0 && !grouped) || !seen_from {
                    placeholders_ok = false;
                }
                grouped_placeholder |= grouped;
                i += 1;
                while i < bytes.len() && bytes[i].is_ascii_digit() {
                    i += 1;
                }
            }
            b'(' => {
                let within = depth == 0 || groups.last() == Some(&true);
                // A list's own parentheses hold values and nothing else
                // (`compared_columns` reads what is in them), so nothing
                // opened inside one is a group.
                groups.push(
                    seen_where
                        && within
                        && !in_list
                        && matches!(before, BeforeParen::Connective | BeforeParen::Open | BeforeParen::List),
                );
                if in_list {
                    placeholders_ok = false;
                }
                in_list = seen_where && within && before == BeforeParen::List;
                before = BeforeParen::Open;
                depth += 1;
                i += 1;
            }
            b')' => {
                groups.pop();
                in_list = false;
                depth -= 1;
                i += 1;
            }
            _ if c.is_ascii_alphabetic() || c == b'_' => {
                let start = i;
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_' || bytes[i] == b'$') {
                    i += 1;
                }
                let word = &sql[start..i];
                if in_list {
                    // A name or a keyword in a list: not a list of values.
                    placeholders_ok = false;
                }
                let after_not = word_was_not;
                word_was_not = word.eq_ignore_ascii_case("NOT");
                before = if ["WHERE", "AND", "OR", "NOT"].iter().any(|k| word.eq_ignore_ascii_case(k)) {
                    BeforeParen::Connective
                } else if word.eq_ignore_ascii_case("IN") && !after_not {
                    BeforeParen::List
                } else {
                    BeforeParen::Other
                };
                if word.eq_ignore_ascii_case("RETURNING") {
                    returning = true;
                }
                if depth != 0 && ["SELECT", "WITH", "VALUES", "TABLE"].iter().any(|k| word.eq_ignore_ascii_case(k)) {
                    nested_select = true;
                }
                if depth == 0 {
                    if first.is_none() {
                        first = Some(word);
                    } else if word.eq_ignore_ascii_case("FROM")
                        && !crate::core::rql::join::follows_distinct(bytes, start)
                    {
                        seen_from = true;
                    } else if ["UNION", "INTERSECT", "EXCEPT"].iter().any(|k| word.eq_ignore_ascii_case(k)) {
                        set_op = true;
                    } else if seen_from {
                        // The filter runs from `WHERE` to the next clause.
                        if word.eq_ignore_ascii_case("WHERE") {
                            seen_where = true;
                        } else if ["GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"]
                            .iter()
                            .any(|k| word.eq_ignore_ascii_case(k))
                        {
                            seen_where = false;
                        }
                    }
                }
            }
            _ => i += 1,
        }
    }
    let first = first?;
    if ["INSERT", "UPDATE", "DELETE"].iter().any(|k| first.eq_ignore_ascii_case(k)) {
        return (!returning).then_some(ValueFreeShape::NoRows);
    }
    // A grouped placeholder beside a subquery anywhere in parentheses: not
    // told apart here, so not vouched for.
    if grouped_placeholder && nested_select {
        return None;
    }
    (first.eq_ignore_ascii_case("SELECT") && seen_from && placeholders_ok && !set_op && !returning && depth == 0)
        .then_some(ValueFreeShape::SameShape)
}

/// What stood before an opening parenthesis, for telling a grouping one
/// (`WHERE (a = 1) AND ((b = 2) OR (c = 3))`) from a list's or a call's.
#[derive(Clone, Copy, PartialEq, Eq)]
enum BeforeParen {
    /// `WHERE`, `AND`, `OR` or `NOT`.
    Connective,
    /// `IN`, not after `NOT`: a list of the filter's values.
    List,
    /// Another opening parenthesis.
    Open,
    Other,
}

fn has_placeholder(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let mut quote: Option<u8> = None;
    for (i, c) in bytes.iter().enumerate() {
        match quote {
            Some(q) => {
                if *c == q {
                    quote = None;
                }
            }
            None => match c {
                b'\'' | b'"' => quote = Some(*c),
                b'$' if bytes.get(i + 1).is_some_and(|d| d.is_ascii_digit()) => return true,
                _ => {}
            },
        }
    }
    false
}

/// A relation's visible column names, for a rewrite that reads them
/// (`window_join`); `None` for a relation the database does not have.
fn relation_column_names(database: &Database, name: &str) -> Option<Vec<String>> {
    let view = database.schema_view(name)?;
    Some(
        view.schema()
            .fields
            .iter()
            .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
            .map(|f| f.name.clone())
            .collect(),
    )
}

/// [`relation_column_names`] and the hidden columns a copy of the relation
/// carries (`cte::carried_hidden_columns`): what `join_on` copies.
fn relation_column_names_carried(database: &Database, name: &str) -> Option<Vec<String>> {
    let mut names = relation_column_names(database, name)?;
    names.extend(crate::core::rql::cte::carried_hidden_columns(name, database));
    Some(names)
}

pub(crate) async fn describe_query(
    database: &Arc<Database>,
    query: &str,
) -> io::Result<Option<(Vec<(String, DbType)>, bool)>> {
    let stmt = query.trim();
    if stmt.is_empty() {
        return Ok(None);
    }
    // An advisory lock call, as the constant it answers (`advisory::shape`):
    // described, it takes nothing.
    if let Some(answer) = advisory::shape(stmt) {
        return Box::pin(describe_query(database, &answer)).await;
    }
    // The text-only passes `rewrite_statement_text` opens with, so what is
    // described is the statement that runs: a statement laid out over lines,
    // catalogue syntax, `ARRAY(SELECT …)` and the shorthands.
    let uncommented = if stmt.contains("--") || stmt.contains("/*") {
        std::borrow::Cow::Owned(crate::core::rql::lexer_s1::strip_sql_comments(stmt))
    } else {
        std::borrow::Cow::Borrowed(stmt)
    };
    let flat = crate::core::sql_scan::flatten_whitespace(&uncommented).into_owned();
    // A quoted name's spaces, as `rewrite_statement_text` stores them.
    let flat = crate::core::sql_scan::spaced_identifiers(&flat).unwrap_or(flat);
    // `search(...)`, its score, highlight and snippet, as the statement
    // runs (`search::sql::rewrite_query`). Left out, a prepared search with
    // one of them in its list was described as nothing and sent its rows
    // anyway.
    #[cfg(feature = "search")]
    let flat = crate::core::search::sql::rewrite_query(database, &flat).unwrap_or(flat);
    let mut catalog = crate::core::sql_scan::catalog_syntax(&flat).into_owned();
    if let std::borrow::Cow::Owned(text) = crate::core::sql_scan::plain_branch_parentheses(&catalog) {
        catalog = text;
    }
    // `doc #>> ARRAY[…]`, as `rewrite_statement_text` reads it: with a
    // placeholder's stand-in in it (`describe_for_wire`), a constant path.
    if let std::borrow::Cow::Owned(text) = crate::core::sql_scan::json_path_arrays(&catalog) {
        catalog = text;
    }
    if let std::borrow::Cow::Owned(text) = crate::core::sql_scan::like_quantified_arrays(&catalog) {
        catalog = text;
    }
    // As it runs: `x = ANY(ARRAY(SELECT …))` is `x = ANY(SELECT …)`. Left
    // out, a grouped statement filtered by one ran but described as NoData.
    if let Some(text) = crate::core::sql_scan::quantified_array_operators(&catalog) {
        catalog = text;
    }
    if let Some(text) = crate::core::rql::more_syntax::rewrite(&catalog) {
        catalog = text;
    }
    if let std::borrow::Cow::Owned(text) = crate::core::sql_scan::within_group(&catalog) {
        catalog = text;
    }
    // As `rewrite_statement_text` reads them: a HAVING with no GROUP BY, a
    // scalar subquery in a join's ON, `COUNT(DISTINCT(x))`. Left out, the
    // statement ran but described as NoData, and node-pg failed on the rows
    // (n8n's executions count).
    {
        let unquoted = crate::core::rql::lateral::unquote_lowercase_qualified(&catalog);
        if unquoted != catalog {
            catalog = unquoted;
        }
    }
    for pass in [
        crate::core::sql_scan::having_without_group as fn(&str) -> Option<String>,
        crate::core::sql_scan::scalar_subqueries_in_join_conditions,
        crate::core::sql_scan::keyword_spellings,
        crate::core::sql_scan::timezone_calls,
        crate::core::sql_scan::computed_reg_casts,
        crate::core::sql_scan::bare_select_aliases,
        crate::core::sql_scan::constant_order_terms,
        crate::core::sql_scan::expand_array_calls,
        crate::core::sql_scan::vector_subscripts,
        crate::core::sql_scan::vector_outputs,
        crate::core::sql_scan::upsert_xmax,
        crate::core::sql_scan::binary_collations_outside_conditions,
    ] {
        if let Some(text) = pass(&catalog) {
            catalog = text;
        }
    }
    // `'t'::regclass` and the like, as `rewrite_statement_text` reads them.
    if let Ok(Some(text)) = crate::core::rql::reg_casts::rewrite(
        &catalog,
        &|name: &str| database.schema_view(name).is_some() || database.views.contains(name),
        &|name: &str| database.types.contains(name) || database.domains.contains(name),
    ) {
        catalog = text;
    }
    let mut arrays = crate::core::sql_scan::array_subqueries(&catalog).into_owned();
    // A FROM-less `EXISTS`, as `rewrite_statement_text` reads it.
    if let Some(text) = crate::core::sql_scan::from_less_exists(&arrays) {
        arrays = text;
    }
    let mut shorthands = crate::core::sql_scan::statement_shorthands(&arrays).into_owned();
    if let Ok(Some(text)) = crate::core::sql_scan::tablesample(&shorthands) {
        shorthands = text;
    }
    if let Ok(Some(text)) = crate::core::sql_scan::row_assignments(&shorthands) {
        shorthands = text;
    }
    if let Ok(Some(text)) = crate::core::sql_scan::named_windows(&shorthands) {
        shorthands = text;
    }
    // Enum types in their stored form, as the statement runs (`user_types`).
    if let Ok(Some(text)) = crate::core::rql::user_types::rewrite(database, &shorthands, None).await {
        shorthands = text;
    }
    if crate::core::sql_scan::contains_ignore_ascii_case(&shorthands, b"_description") {
        let comments = crate::core::rql::comments::load(database, None).await;
        if let Some(text) = crate::core::rql::comments::rewrite_calls(&shorthands, database, &comments) {
            shorthands = text;
        }
    }
    let stmt = shorthands.trim();
    // Folded as it runs (`execute_single_statement`).
    let folded = crate::core::sql_scan::fold_core_statement(stmt);
    let stmt = folded.as_ref();
    // A view read as the derived table it stands for, as the execute path
    // reads it (`rql::views`), so the description is of the same statement.
    // A `MERGE … RETURNING`: its list, as a query over its source.
    if let Some(Ok(merge)) = crate::core::rql::merge::parse_merge(stmt) {
        return match merge_exec::describe_text(database, &merge) {
            Some(text) => Box::pin(describe_query(database, &text)).await,
            None => Ok(None),
        };
    }
    let inlined_calls;
    let stmt = match crate::core::rql::functions::inline_calls(database, stmt, None, None, false).await {
        Ok(Some(text)) => {
            inlined_calls = text;
            inlined_calls.as_str()
        }
        _ => stmt,
    };
    let expanded_views;
    let stmt = match crate::core::rql::views::expand(database, stmt, None, Default::default()).await {
        Ok(Some(text)) => {
            // A function a view's query calls, as the execute path puts it in.
            expanded_views = match crate::core::rql::functions::inline_calls(database, &text, None, None, false).await {
                Ok(Some(inlined)) => inlined,
                _ => text,
            };
            expanded_views.as_str()
        }
        _ => stmt,
    };
    // A sequence read as a relation, as its row (`sequence_statements`).
    let sequence_rows;
    let stmt = match crate::core::rql::sequence_catalog::relations_as_rows(database, stmt) {
        Ok(Some(text)) => {
            sequence_rows = text;
            sequence_rows.as_str()
        }
        _ => stmt,
    };
    // An outer column a subquery names bare, qualified by its relation
    // (`rql::outer_columns`), so the correlated passes below find it.
    let qualified_outer;
    let stmt = match crate::core::rql::outer_columns::qualify_in(database, stmt) {
        Some(text) => {
            qualified_outer = text;
            qualified_outer.as_str()
        }
        None => stmt,
    };
    // And a correlated scalar subquery as the `LATERAL` join it runs as.
    let correlated;
    let stmt = match crate::core::rql::correlated::rewrite_select(stmt) {
        Some(Ok(rewritten)) => {
            correlated = rewritten;
            correlated.as_str()
        }
        _ => stmt,
    };
    // A SELECT's subqueries are replaced by their answers before it runs
    // (the execute path's `substitute_in_subqueries`), so it is described in
    // that form too. Described as written, a scalar subquery in the select
    // list was not a column the parser could type: the portal answered
    // NoData, Execute sent rows anyway, and a client read "server sent data
    // without prior row description".
    //
    // Not over a catalogue relation: its subquery cannot run until the
    // relation is built, which the catalogue arm below does before it
    // describes. Tried here, every prepared pgjdbc/Hibernate lookup such as
    // `oid IN (SELECT pg_class.oid FROM pg_class JOIN pg_namespace …)` logged
    // "Cannot plan join: relation 'pg_class' does not exist" (38 per Keycloak
    // install) and fell through to that arm anyway.
    // A computed `FROM` item's own first, each with its type: the pass below
    // writes a bare literal, and `unnest(ARRAY[(SELECT id …)])` over a uuid
    // was described as text.
    let item_values = if crate::core::rql::subquery::find_scalar_subquery(stmt).is_some()
        && crate::core::rql::catalog_views::view_of_statement(stmt).is_none()
    {
        let form = crate::core::rql::table_functions::select_list_form(stmt);
        let text = form.as_deref().unwrap_or(stmt);
        Box::pin(crate::core::rql::executor::items_with_values(text, database, crate::core::mvcc::transaction::FROZEN_TX)).await
    } else {
        None
    };
    let stmt = item_values.as_deref().unwrap_or(stmt);
    let substituted;
    let stmt = if stmt.as_bytes().get(..6).is_some_and(|w| w.eq_ignore_ascii_case(b"SELECT"))
        && crate::core::rql::catalog_views::view_of_statement(stmt).is_none()
        && (crate::core::rql::subquery::find_in_subquery(stmt).is_some()
            || crate::core::rql::subquery::find_exists(stmt).is_some()
            || crate::core::rql::subquery::find_scalar_subquery(stmt).is_some())
    {
        match crate::core::rql::executor::substitute_in_subqueries(stmt, database, crate::core::mvcc::transaction::FROZEN_TX).await {
            Ok(s) => {
                substituted = s;
                substituted.as_str()
            }
            Err(_) => stmt,
        }
    } else {
        stmt
    };
    // Described as it runs: a `DISTINCT ON` the executor rewrites over a
    // derived table (`execute_single_statement`) is described in that form.
    let typed_literals = crate::core::sql_scan::typed_literals_as_casts(stmt);
    let stmt = typed_literals.as_deref().unwrap_or(stmt);
    let date_add = crate::core::sql_scan::date_add_as_arithmetic(stmt);
    let stmt = date_add.as_deref().unwrap_or(stmt);
    let quantified = crate::core::sql_scan::quantified_subqueries(stmt).ok().flatten();
    let stmt = quantified.as_deref().unwrap_or(stmt);
    let unwrapped = crate::core::rql::nested_join::unwrap_leading_group(stmt);
    let stmt = unwrapped.as_deref().unwrap_or(stmt);
    let join_using = match crate::core::rql::join_using::rewrite_statement(stmt, &|name| relation_column_names(database, name)) {
        Some(Ok(text)) => Some(text),
        _ => None,
    };
    let stmt = join_using.as_deref().unwrap_or(stmt);
    let grouping_sets = match crate::core::rql::grouping_sets::rewrite_statement(stmt) {
        Some(Ok(text)) => Some(text),
        _ => None,
    };
    let stmt = grouping_sets.as_deref().unwrap_or(stmt);
    let window_join = crate::core::rql::window_join::rewrite_statement(stmt, &|name| relation_column_names(database, name));
    let stmt = window_join.as_deref().unwrap_or(stmt);
    let nested_join = crate::core::rql::nested_join::rewrite_statement(stmt, &|name| relation_column_names(database, name));
    let stmt = nested_join.as_deref().unwrap_or(stmt);
    let join_on = crate::core::rql::join_on::rewrite_statement(stmt, &|name| relation_column_names_carried(database, name));
    let stmt = join_on.as_deref().unwrap_or(stmt);
    let distinct_on = crate::core::rql::distinct_on::rewrite_statement(stmt);
    let stmt = distinct_on.as_deref().unwrap_or(stmt);
    let grouped_order = crate::core::rql::distinct_on::rewrite_grouped_order(stmt);
    let stmt = grouped_order.as_deref().unwrap_or(stmt);
    // A `WITH` prefix is stripped and the statement it introduces is described
    // instead — but the outer query usually reads a CTE *as its source
    // relation*, and that name is not in `database.tables`. Describing the
    // outer statement alone therefore answered `None` for every ordinary
    // `WITH … SELECT … FROM <cte>`: the client got `NoData`, `Execute` sent
    // the rows anyway, and every field came back unreadable — the right row
    // count with no columns, which is the quietest way to be wrong.
    //
    // So each CTE body is described first and its columns become a relation
    // the outer statement can be described against, exactly as the derived
    // table below already does. Describing is not materialising: no CTE is
    // built, and each body is only resolved for its column types. They are
    // accumulated in order so a later CTE may read an earlier one, which is
    // the order `WITH a AS (…), b AS (… FROM a)` is written in.
    if let Ok(Some((defs, outer))) = crate::core::rql::cte::split_with(stmt) {
        let mut relations = Box::pin(cte_relations(database, &defs)).await?;
        // A CTE named like a real table (`WITH t2 AS (…) SELECT * FROM
        // t2`): the outer statement reads it under a name of its own, its
        // name kept as the alias, or it was described as the table (its
        // columns' names, or nothing while rows came).
        let mut outer = outer;
        for (k, (name, _)) in relations.iter_mut().enumerate() {
            if database.schema_view(name).is_some() || database.views.contains(name) {
                let scratch = format!("__described_cte_{k}");
                outer = relation_named_as(&outer, name, &scratch);
                *name = scratch;
            }
        }
        if let Some((fields, true)) = Box::pin(describe_resolved(database, &outer, &relations)).await? {
            return Ok(Some((widen_union_fields(database, &outer, &relations, fields).await?, true)));
        }
        if let Some((fields, true)) = Box::pin(describe_over_derived(database, &outer, &relations)).await? {
            return Ok(Some((fields, true)));
        }
        // A scalar subquery reading a CTE (`(SELECT COUNT(*) FROM batch)`,
        // n8n's statistics flush): typed against the CTEs as a NULL of its
        // type. Run to substitute its answer, it found no relation of that
        // name, and the statement was described as returning nothing.
        let typed = Box::pin(scalar_subqueries_as_typed_nulls(database, &outer, &relations)).await?;
        let changed = typed.is_some();
        let typed = typed.unwrap_or_else(|| outer.clone());
        if changed {
            if let Some((fields, true)) = Box::pin(describe_resolved(database, &typed, &relations)).await? {
                return Ok(Some((widen_union_fields(database, &typed, &relations, fields).await?, true)));
            }
        }
    }

    // A `LATERAL` item (`core::rql::lateral`): described from its body with
    // each outer value a NULL of its type, nothing run, and the statement
    // described against it as a relation under its alias. Several in turn,
    // each one's description a relation the next is described with; one
    // that reads an earlier LATERAL item is not described this way.
    let implicit = crate::core::rql::lateral::with_implicit_marked(stmt);
    let stmt = implicit.as_deref().unwrap_or(stmt);
    if crate::core::rql::lateral::next_item(stmt).is_some() {
        let mut text = stmt.to_string();
        let mut relations: Vec<(String, ScratchFields)> = Vec::new();
        let mut described_all = true;
        for index in 0..16usize {
            let Some(item) = crate::core::rql::lateral::next_item(&text) else { break };
            let Ok(item) = item else {
                described_all = false;
                break;
            };
            let Ok(item) = crate::core::rql::lateral::qualify_outer_columns(&text, &item, database).await else {
                described_all = false;
                break;
            };
            // As it runs (`lateral::materialize`).
            let item = crate::core::rql::lateral::fold_inner_join_keys(&text, item, database);
            let body = match crate::core::rql::lateral::every_outer_reference(&text, &item) {
                Ok(outers) if outers.is_empty() => Some(item.body.clone()),
                Ok(outers) => crate::core::rql::lateral::null_body_over(database, &item, &outers).await.ok(),
                Err(_) => None,
            };
            let columns = match body {
                Some(body) => Box::pin(describe_query(database, &body)).await?.map(|(columns, _)| columns),
                None => None,
            };
            let Some(mut columns) = columns else {
                described_all = false;
                break;
            };
            if let Some(names) = &item.columns {
                for (column, name) in columns.iter_mut().zip(names) {
                    column.0 = name.clone();
                }
            }
            let name = format!("__described_lateral_{index}");
            text = crate::core::rql::lateral::rewrite_for_describe(&text, &item, &name);
            relations.push((name, scratch_fields(&columns)));
        }
        if described_all {
            // A computed item beside the LATERAL ones (`… CROSS JOIN LATERAL
            // (…) s JOIN unnest($2::text[]) AS ind(name) ON ind.name =
            // s.suffix`): named as the relation it is materialised as, or
            // neither resolver below knows it and a prepared statement sent
            // its rows with no column names.
            for index in 0..16usize {
                let Some(item) = crate::core::rql::table_functions::next_item(&text) else { break };
                let Ok(columns) = crate::core::rql::table_functions::columns_of(&item) else { break };
                let name = format!("__described_fn_{index}");
                text = format!("{}{} {}{}", &text[..item.start], name, item.alias, &text[item.end..]);
                relations.push((name, scratch_fields(&columns)));
            }
            if let Some(described) = Box::pin(describe_resolved(database, &text, &relations)).await? {
                return Ok(Some(described));
            }
            // An item whose outer relation is a derived table (`FROM
            // (SELECT …) r LEFT JOIN LATERAL (… r.k …)`, what a correlated
            // scalar subquery over a derived table becomes): the plain
            // resolver knows no derived table, so the statement described
            // as NoData and its rows were sent anyway (psql: "server sent
            // data without prior row description"; protocheck).
            if let Some(described) = Box::pin(describe_over_derived(database, &text, &relations)).await? {
                return Ok(Some(described));
            }
        }
    }

    // A derived table is *not* materialised here, deliberately. Doing that
    // describes by executing: the inner query runs with the describe's stand-in
    // literals substituted, so `WHERE domain_id = NULL` and `LIMIT NULL`
    // reached the planner and filled the log with errors for statements that
    // were about to run correctly. Describe must not have side effects.
    //
    // The shape that matters is an aggregate over a derived table — how every
    // paginated count is written — and its type does not depend on the inner
    // relation at all.
    if let Some(fields) = describe_aggregate_over_derived(stmt) {
        return Ok(Some((fields, true)));
    }

    // Anything else over a derived table: resolve the *inner* query's columns
    // and describe the outer statement against them.
    //
    // This is the general form of the special case above, and it is what makes
    // a paginated rollup describable — `SELECT COALESCE(AVG(q.t)::bigint, 0) AS
    // avg_bytes FROM ( … GROUP BY … ) q` computes the right answer and handed
    // the client *no columns*, so every `try_get` failed. Only `COUNT` was
    // answered before, because only its type is fixed regardless of the inner
    // relation.
    //
    // Nothing is materialised: the alias's schema comes from describing the
    // inner query, which is the same question asked one level down, and the
    // outer statement is rewritten to name the alias as an ordinary relation.
    // A computed `FROM` item (`generate_series(…) g`, `unnest(…)`, `(VALUES
    // …) v(x)`), and a select list that is only such a call: described as
    // the relation the executor materialises for it, from its constant
    // arguments, without creating anything.
    //
    // What that pass named is kept for the derived tables' pass below: a
    // statement with both (`FROM (SELECT …) q JOIN unnest($1::text[]) AS
    // n(name) ON …`) was described by neither, and a prepared one sent its
    // rows with no column names.
    let mut computed_named: Option<(String, Vec<(String, ScratchFields)>)> = None;
    {
        let mut text = crate::core::rql::table_functions::select_list_form(stmt).unwrap_or_else(|| stmt.to_string());
        let mut relations: Vec<(String, ScratchFields)> = Vec::new();
        for index in 0..16usize {
            let Some(item) = crate::core::rql::table_functions::next_item(&text) else {
                break;
            };
            let columns = match crate::core::rql::table_functions::columns_of(&item) {
                Ok(columns) => columns,
                // An implicit `LATERAL` item, described as one below.
                Err(e) if crate::core::rql::lateral::is_outer_reference_refusal(&e) => {
                    text = crate::core::rql::lateral::mark_implicit(&text, item.start);
                    continue;
                }
                Err(_) => break,
            };
            let name = format!("__described_fn_{}", index);
            text = format!("{}{} {}{}", &text[..item.start], name, item.alias, &text[item.end..]);
            relations.push((name, scratch_fields(&columns)));
        }
        if !relations.is_empty() {
            if let Some(described) = Box::pin(describe_resolved(database, &text, &relations)).await? {
                return Ok(Some(described));
            }
            computed_named = Some((text, relations));
        }
    }
    //
    // Every derived table, each body described as a statement of its own:
    // only the first was resolved, and only by the plain resolver, so a
    // derived table inside another (`FROM (SELECT … FROM (SELECT …) a) b`)
    // or beside one (`FROM (…) a JOIN (…) b`) was described as `NoData` and
    // its rows then sent anyway ("DataRow field count does not match").
    {
        let (mut rewritten, mut relations) = computed_named.unwrap_or_else(|| (stmt.to_string(), Vec::new()));
        let computed = relations.len();
        for _ in 0..16usize {
            let Some((start, end, inner, alias)) = crate::core::rql::cte::next_derived_table(&rewritten) else {
                break;
            };
            let Some((columns, _)) = Box::pin(describe_query(database, &inner)).await? else {
                break;
            };
            // Under a name of its own (`describe_over_derived`): as `t2 t2`
            // it was the real table `t2` where one exists.
            let scratch = format!("__described_derived_{}", relations.len());
            rewritten = format!("{}{} {}{}", &rewritten[..start], scratch, alias, &rewritten[end..]);
            let columns = with_collation_companions(database, &inner, columns);
            relations.push((scratch, scratch_fields(&columns)));
        }
        if relations.len() > computed {
            if let Some((fields, is_select)) = Box::pin(describe_resolved(database, &rewritten, &relations)).await? {
                return Ok(Some((widen_union_fields(database, stmt, &[], fields).await?, is_select)));
            }
        }
    }

    // A parenthesised first branch of a `UNION` is described on its own, as
    // the simple query path plans it.
    let first_branch = match crate::core::rql::join::split_union(stmt) {
        Some(Ok(parts)) => parts.branches.into_iter().next(),
        _ => None,
    };
    let described = match describe_resolved(database, first_branch.as_deref().unwrap_or(stmt), &[]).await? {
        Some(described) => Some(described),
        // A first branch the plain resolver cannot take (a GROUP BY over a
        // derived table, a correlated subquery): described as a statement of
        // its own, through every pass above. Left NoData, a set operation
        // holding one sent its rows anyway, and inside a LATERAL item its
        // columns were typed text ("operator does not exist: integer =
        // text"; protocheck's nested generator).
        None => match first_branch.as_deref() {
            Some(branch) if branch.trim() != stmt.trim() => Box::pin(describe_query(database, branch)).await?,
            _ => None,
        },
    };
    match described {
        Some((fields, is_select)) => Ok(Some((widen_union_fields(database, stmt, &[], fields).await?, is_select))),
        None => Ok(None),
    }
}

/// `columns` (a derived table's, described) with the hidden collation
/// companion (`__cia_name`) of each that is a case-insensitive column of a
/// table `inner` reads, as the materialised derived table carries it. Left
/// out, a join of such a column to the derived table's could not tell which
/// collation to use, and the prepared statement was described as no columns
/// (Grafana's alert rule delete on MySQL: 0 columns, then "busy buffer").
fn with_collation_companions(database: &Arc<Database>, inner: &str, mut columns: Vec<(String, DbType)>) -> Vec<(String, DbType)> {
    let lower = inner.to_ascii_lowercase();
    let tables: Vec<String> = database.table_names().into_iter().filter(|t| lower.contains(&t.to_ascii_lowercase())).collect();
    let mut extra = Vec::new();
    for (name, _) in &columns {
        for table in &tables {
            let Some(view) = database.schema_view(table) else { continue };
            let companion = view.schema().fields.iter().find(|f| {
                !f.is_deleted
                    && crate::core::rql::collation::companion_of(&f.name).is_some_and(|(base, _)| base.eq_ignore_ascii_case(name))
            });
            if let Some(f) = companion {
                if !extra.iter().any(|(n, _): &(String, DbType)| n == &f.name) {
                    extra.push((f.name.clone(), f.db_type.clone()));
                }
                break;
            }
        }
    }
    columns.extend(extra);
    columns
}

/// `text` with each derived table in it described and named as a relation, then
/// described against those and `relations`. A CTE body reading a derived table
/// (`WITH r AS (SELECT id FROM (SELECT …) x) SELECT … FROM r`) is described
/// this way: the plain resolver knows no derived table, so the body went
/// undescribed, the CTE list stopped there, and the client got a row
/// description with no columns before the rows. A derived table is described
/// against the earlier CTEs first, as it may read one; nothing is materialised.
async fn describe_over_derived(
    database: &Arc<Database>,
    text: &str,
    relations: &[(String, ScratchFields)],
) -> io::Result<Option<(Vec<(String, DbType)>, bool)>> {
    let mut rewritten = text.to_string();
    let mut all = relations.to_vec();
    let mut found = false;
    for _ in 0..16usize {
        let Some((start, end, inner, alias)) = crate::core::rql::cte::next_derived_table(&rewritten) else {
            break;
        };
        let columns = match Box::pin(describe_resolved(database, &inner, &all)).await? {
            Some((columns, _)) => Some(columns),
            None => match Box::pin(describe_over_derived(database, &inner, &all)).await? {
                Some((columns, _)) => Some(columns),
                None => Box::pin(describe_query(database, &inner)).await?.map(|(columns, _)| columns),
            },
        };
        let Some(columns) = columns else {
            return Ok(None);
        };
        // Under a name of its own, with the alias kept: described as `t2 t2`
        // it was the real table `t2` where one exists (Grafana names its
        // derived table t2), whose columns the statement does not read, and
        // the statement was described as returning nothing while its rows
        // came.
        let scratch = format!("__described_derived_{}", all.len());
        rewritten = format!("{}{} {}{}", &rewritten[..start], scratch, alias, &rewritten[end..]);
        let columns = with_collation_companions(database, &inner, columns);
        all.push((scratch, scratch_fields(&columns)));
        found = true;
    }
    if !found {
        return Ok(None);
    }
    Box::pin(describe_resolved(database, &rewritten, &all)).await
}

/// `text` with each scalar subquery, correlated or not, replaced by a NULL
/// of the type it answers (`CAST(NULL AS bigint)`), typed against
/// `relations` (the statement's CTEs) as well as the tables; `None` when it
/// has none that can be typed so. A correlated one in a CTE's body too: the
/// body was described as nothing, a prepared statement over it answered
/// NoData and then sent rows, and the MySQL front end, which writes a
/// result's column header from that description, sent rows with no header,
/// which desynchronised the connection (protocheck's cache run).
async fn scalar_subqueries_as_typed_nulls(
    database: &Arc<Database>,
    text: &str,
    relations: &[(String, ScratchFields)],
) -> io::Result<Option<String>> {
    let mut typed = text.to_string();
    let mut changed = false;
    for _ in 0..16 {
        // A correlated one too (n8n's `(SELECT COUNT(*) FROM t s WHERE
        // s.job = r.job …)` over a RETURNING CTE): a count is a bigint
        // whatever it reads; anything else as its body describes.
        let Some(found) = crate::core::rql::subquery::find_scalar_subquery(&typed)
            .or_else(|| crate::core::rql::subquery::find_correlated_scalar_subquery(&typed))
        else {
            break;
        };
        let end = if typed[..found.end].ends_with(')') { found.end } else { found.end + 1 };
        let counts = crate::core::rql::cte::select_list_of(&found.inner_sql).is_some_and(|list| {
            let item = list.trim();
            let item = crate::core::rql::join::split_expr_alias(item).0.trim();
            item.get(..6).is_some_and(|w| w.eq_ignore_ascii_case("COUNT("))
                && crate::core::rql::expr::matching_paren(item, 5) == Some(item.len() - 1)
        });
        let ty = if counts {
            Some("BIGINT")
        } else {
            match Box::pin(describe_resolved(database, &found.inner_sql, relations)).await? {
                Some((fields, true)) if fields.len() == 1 => crate::core::rql::cte::sql_type_name(&fields[0].1),
                _ => None,
            }
        };
        let Some(name) = ty else { break };
        typed = format!("{}CAST(NULL AS {name}){}", &typed[..found.start], &typed[end..]);
        changed = true;
    }
    Ok(changed.then_some(typed))
}

/// Each CTE of `defs` as a relation the statement after them can be described
/// against: its body's columns, under its name and its column list. Nothing
/// is materialised. They are accumulated in order so a later CTE may read an
/// earlier one; a body that cannot be resolved ends the list there.
async fn cte_relations(
    database: &Arc<Database>,
    defs: &[crate::core::rql::cte::CteDef],
) -> io::Result<Vec<(String, ScratchFields)>> {
    let mut relations: Vec<(String, ScratchFields)> = Vec::new();
    for def in defs {
        // A recursive definition is typed by its non-recursive term, as
        // PostgreSQL types it: the whole body reads itself, which is no
        // relation yet.
        let values_anchor;
        let body = match crate::core::rql::cte::recursive_split(def, &def.body) {
            Some(Ok((anchor, _, _))) => {
                values_anchor = crate::core::rql::cte::values_as_select(anchor);
                values_anchor.as_deref().unwrap_or(anchor)
            }
            Some(Err(e)) => return Err(std::io::Error::other(e)),
            None => def.body.as_str(),
        };
        let mut described = match Box::pin(describe_resolved(database, body, &relations)).await? {
            Some(described) => Some(described),
            None => Box::pin(describe_over_derived(database, body, &relations)).await?,
        };
        if described.is_none()
            && let Some(typed) = Box::pin(scalar_subqueries_as_typed_nulls(database, body, &relations)).await?
        {
            described = match Box::pin(describe_resolved(database, &typed, &relations)).await? {
                Some(described) => Some(described),
                None => Box::pin(describe_over_derived(database, &typed, &relations)).await?,
            };
        }
        // A body reading no earlier CTE is a statement of its own, described
        // through every pass (`describe_query`): one the two resolvers above
        // do not take (a grouped body filtered by `x = ANY(SELECT … FROM t,
        // unnest(t.xs) …)`) left the statement described as NoData, its rows
        // sent with no column names.
        if described.is_none()
            && !relations.iter().any(|(name, _)| crate::core::sql_scan::contains_ignore_ascii_case(body, name.as_bytes()))
        {
            described = Box::pin(describe_query(database, body)).await.ok().flatten();
        }
        match described {
            // A body that is itself a `UNION` is materialised with its rows
            // widened, so its relation has the wider column too. A column
            // list renames what it describes, as it renames the relation.
            Some((columns, _)) => {
                let columns = widen_union_fields(database, body, &relations, columns).await?;
                let columns = crate::core::rql::cte::described_names(def, columns).map_err(std::io::Error::other)?;
                relations.push((def.name.clone(), scratch_fields(&columns)));
            }
            // A body of named constants has no relation to resolve; it is
            // described by the same reading that materialises it.
            None => match crate::core::rql::cte::constant_body(&def.body) {
                Some(constants) => {
                    let columns: Vec<(String, DbType)> =
                        constants.into_iter().map(|c| (c.label, c.db_type)).collect();
                    let columns = crate::core::rql::cte::described_names(def, columns).map_err(std::io::Error::other)?;
                    relations.push((def.name.clone(), scratch_fields(&columns)));
                }
                // A body this cannot resolve leaves the rest unresolvable
                // too. The outer statement is still tried below: it may not
                // read the CTE at all, which is the shape that always worked.
                None => break,
            },
        }
    }
    Ok(relations)
}

/// The columns of the relations a statement makes for itself — its CTEs, and
/// its derived tables by alias — for typing its parameters
/// (`param_infer::Scratch`). Inferred from real tables alone, a `$1` compared
/// with a CTE's or a derived table's column was described as `text`, and
/// tokio-postgres and sqlx refused to bind an integer to it.
///
/// Each body is described with its placeholders replaced by a stand-in, as
/// a statement describe does (`describe_for_wire`); a relation is taken from
/// the first stand-in that resolves it. Nothing is run.
async fn param_scratch_relations(database: &Arc<Database>, sql: &str) -> Vec<(String, Vec<(String, i32)>)> {
    let mut found: Vec<(String, Vec<(String, i32)>)> = Vec::new();
    // The catalogue relations it names, by their columns: `pg_type t …
    // WHERE t.oid = $1` is a bigint, not the text a parameter with no
    // relation to read was taken for.
    for view in crate::core::rql::catalog_views::views_named(sql) {
        if let Some(columns) = crate::core::rql::catalog_views::columns_of(view) {
            found.push((view.to_string(), columns.iter().map(|(n, t)| (n.to_string(), t.pg_oid() as i32)).collect()));
        }
    }
    let with = crate::core::rql::cte::split_with(sql).ok().flatten();
    if with.is_none() && crate::core::rql::cte::next_derived_table(sql).is_none() {
        return found;
    }
    for stand_in in ["NULL", "1", "'1'"] {
        let text = substitute_placeholders(sql, stand_in);
        let mut relations = match crate::core::rql::cte::split_with(&text) {
            Ok(Some((defs, _))) => Box::pin(cte_relations(database, &defs)).await.unwrap_or_default(),
            _ => Vec::new(),
        };
        for (name, fields) in &relations {
            add_scratch(&mut found, name, fields);
        }
        let mut budget = 16usize;
        derived_relations(database, text, &mut relations, &mut found, &mut budget).await;
    }
    found
}

/// Records a relation's columns under `name`, unless one is already there.
fn add_scratch(found: &mut Vec<(String, Vec<(String, i32)>)>, name: &str, fields: &ScratchFields) {
    if !found.iter().any(|(n, _)| n.eq_ignore_ascii_case(name)) {
        let columns = fields.iter().map(|f| (f.name.clone(), f.db_type.pg_oid() as i32)).collect();
        found.push((name.to_string(), columns));
    }
}

/// Each derived table in `text`, the CTE bodies' among them, recorded under
/// its alias: the innermost first, so one that reads another is described
/// against it. Returns `text` with each replaced by the name it was described
/// under. At most `budget` of them, as the executor materialises.
fn derived_relations<'a>(
    database: &'a Arc<Database>,
    text: String,
    relations: &'a mut Vec<(String, ScratchFields)>,
    found: &'a mut Vec<(String, Vec<(String, i32)>)>,
    budget: &'a mut usize,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = String> + Send + 'a>> {
    Box::pin(async move {
        let mut rest = text;
        while *budget > 0 {
            let Some((start, end, inner, alias)) = crate::core::rql::cte::next_derived_table(&rest) else {
                break;
            };
            *budget -= 1;
            let name = format!("__param_derived_{budget}");
            let inner = derived_relations(database, inner, relations, found, budget).await;
            if let Ok(Some((columns, _))) = Box::pin(describe_resolved(database, &inner, relations)).await {
                let columns = with_collation_companions(database, &inner, columns);
                let fields = scratch_fields(&columns);
                add_scratch(found, &alias, &fields);
                relations.push((name.clone(), fields));
            }
            rest = format!("{}{} {}{}", &rest[..start], name, alias, &rest[end..]);
        }
        rest
    })
}

/// A `UNION` is described by its first branch, but a column that is `int`
/// there and `bigint` in another is a `bigint`, and the executor sends its
/// values as one. Described as the first branch's `int`, the wider values did
/// not fit the description and went out as NULL. Anything but a `UNION` is
/// returned as it is.
///
/// Every path of `describe_query` that can reach the executor's `UNION` comes
/// through here, with the relations it resolved. The executor runs the
/// statement after its CTEs and derived tables are materialised into real
/// relations, and widens by their columns; a describe that did not see them
/// said `int` for a column whose every value, the `int` rows too, was sent as
/// a `bigint`. So the derived tables still inline in `sql` are resolved here
/// as the executor materialises them, each under a name of its own: two
/// branches may each read a derived table called `q`.
///
/// The branches are taken from the text whether or not its trailing clauses
/// read: a prepared `LIMIT $1` is described with a stand-in that the `UNION`
/// splitter refuses, and executed with a number it accepts.
async fn widen_union_fields(
    database: &Arc<Database>,
    sql: &str,
    relations: &[(String, ScratchFields)],
    fields: Vec<(String, DbType)>,
) -> io::Result<Vec<(String, DbType)>> {
    if crate::core::rql::join::union_branches(sql).is_none() {
        return Ok(fields);
    }
    let mut text = sql.to_string();
    let mut relations = relations.to_vec();
    // Bounded as the executor's materialisation is: each pass replaces one
    // derived table with a name.
    for index in 0..16usize {
        let Some((start, end, inner, alias)) = crate::core::rql::cte::next_derived_table(&text) else {
            break;
        };
        // One that cannot be resolved leaves its branch's columns unknown,
        // which widens nothing there.
        let Some((columns, _)) = Box::pin(describe_resolved(database, &inner, &relations)).await? else {
            break;
        };
        let columns = Box::pin(widen_union_fields(database, &inner, &relations, columns)).await?;
        let name = format!("__described_derived_{}", index);
        text = format!("{}{} {}{}", &text[..start], name, alias, &text[end..]);
        relations.push((name, scratch_fields(&columns)));
    }
    let Some(branches) = crate::core::rql::join::union_branches(&text) else {
        return Ok(fields);
    };
    Ok(union_bpchar_fields(
        &branches,
        database,
        widen_fields_by(crate::core::rql::set_ops::widened_branch_integers(&branches, database, &relations), fields),
    ))
}

/// A `UNION` column described from its first branch as `character(n)`
/// (`DbType::BPCHAR`) is padded to `n` only when every branch yields
/// `character(n)` of that length there. Otherwise it is PostgreSQL's
/// `bpchar` with no length (the first branch's type wins where each casts
/// to the other, as `character` and `text` do): shown as stored, which is
/// right for a text branch's value and leaves a `character(n)` branch's
/// unpadded. A branch this cannot read (a join, a derived table) counts as
/// another length.
fn union_bpchar_fields(
    branches: &[String],
    database: &Arc<Database>,
    mut fields: Vec<(String, DbType)>,
) -> Vec<(String, DbType)> {
    if !fields.iter().any(|(_, t)| matches!(t, DbType::BPCHAR(_))) {
        return fields;
    }
    // Each branch's `character(n)` length per output position, where it has one.
    let widths: Vec<Vec<Option<u32>>> = branches
        .iter()
        .map(|branch| crate::core::rql::set_ops::branch_bpchar_widths(branch, database))
        .collect();
    for (at, (_, ty)) in fields.iter_mut().enumerate() {
        let DbType::BPCHAR(n) = *ty else { continue };
        let each: Vec<Option<u32>> = widths.iter().map(|w| w.get(at).copied().flatten()).collect();
        *ty = if each.iter().all(|w| *w == Some(u32::from(n))) {
            DbType::BPCHAR(n)
        } else {
            DbType::BPCHAR(0)
        };
    }
    fields
}

/// Sets each field that [`crate::core::rql::set_ops::widened_integers`]
/// widens to its wider type.
fn widen_fields_by(
    widened: Vec<Option<DbType>>,
    mut fields: Vec<(String, DbType)>,
) -> Vec<(String, DbType)> {
    for (field, wide) in fields.iter_mut().zip(widened) {
        if let Some(wide) = wide {
            field.1 = wide;
        }
    }
    fields
}

/// The columns of a relation that exists only while one statement is described.
type ScratchFields = crate::core::rql::cte::ScratchFields;

/// Turns a described column list into a schema the planner can resolve names
/// against.
///
/// Offsets are laid out as a real table's would be. Nothing is registered
/// anywhere: this exists for the length of one describe.
fn scratch_fields(columns: &[(String, DbType)]) -> ScratchFields {
    let mut fields: ScratchFields = smallvec::SmallVec::new();
    let mut offset = 0u64;
    for (order, (name, ty)) in columns.iter().enumerate() {
        let size = ty.get_size();
        fields.push(crate::core::row::schema::SchemaField::new(
            name.to_string(),
            ty.clone(),
            size,
            offset,
            order as u64,
            false,
        ));
        offset += size as u64;
    }
    fields
}

/// Describes `SELECT <aggregates> FROM ( … ) alias` without running the inner
/// query.
///
/// Only aggregates whose result type is fixed are answered — `COUNT` is one,
/// and it is the case that matters, since a paginated count is written this way
/// by every ORM. Anything whose type depends on the inner relation returns
/// `None` and is described the ordinary way.
fn describe_aggregate_over_derived(stmt: &str) -> Option<Vec<(String, DbType)>> {
    let upper = stmt.trim_start().to_ascii_uppercase();
    if !upper.starts_with("SELECT") {
        return None;
    }
    let from_at = crate::core::rql::join::find_keyword(stmt, "FROM", 0)?;
    if !stmt[from_at + "FROM".len()..].trim_start().starts_with('(') {
        return None;
    }

    let select_list = stmt["SELECT".len()..from_at].trim();
    let mut fields: Vec<(String, DbType)> = Vec::new();
    for item in crate::core::rql::join::split_top_level_commas(select_list) {
        let item = item.trim();
        let (expr, alias) = crate::core::rql::lexer_query::split_alias(item);
        let open = expr.find('(')?;
        if !expr[..open].trim().eq_ignore_ascii_case("COUNT") {
            return None;
        }
        // `count(*)::int` is an integer: typed bigint whatever followed the
        // call, node-pg read the count as the string "1" (an int8), and
        // `count + 1` was "11". A cast decides the type; anything else after
        // the call is described the ordinary way.
        let close = crate::core::rql::expr::matching_paren(expr, open)?;
        let rest = expr[close + 1..].trim();
        let db_type = if rest.is_empty() {
            DbType::I64
        } else if let Some(target) = rest.strip_prefix("::") {
            if target.contains("::") {
                return None;
            }
            crate::core::rql::expr::cast_target(target)?
        } else {
            return None;
        };
        let label = alias.unwrap_or_else(|| "count".to_string());
        fields.push((label, db_type));
    }
    if fields.is_empty() {
        None
    } else {
        Some(fields)
    }
}

/// Describes a statement whose CTEs and derived tables are already relations.
/// The same statement with everything from `WHERE` onwards removed.
///
/// Only for describing: the output columns of a `SELECT` are decided by its
/// select list and its relation, never by its predicate, so a predicate the
/// describe-time parser cannot read is not a reason to answer "no columns".
/// Returns `None` when there is no `WHERE` to drop, in which case the failure
/// was something else and the caller should not pretend otherwise.
/// `sql` without its top-level WHERE clause, the rest kept (GROUP BY,
/// HAVING, ORDER BY, LIMIT): what a description reads is the same.
pub(crate) fn without_where(sql: &str) -> Option<String> {
    use crate::core::rql::join::find_keyword;
    let at = find_keyword(sql, "WHERE", 0)?;
    let end = ["GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"]
        .iter()
        .filter_map(|k| find_keyword(sql, k, at))
        .min()
        .unwrap_or(sql.len());
    Some(format!("{} {}", sql[..at].trim_end(), &sql[end..]).trim_end().to_string())
}

fn describe_without_predicate(sql: &str) -> Option<String> {
    let at = crate::core::rql::join::find_keyword(sql, "WHERE", 0)?;
    Some(sql[..at].trim_end().to_string())
}

async fn describe_resolved(
    database: &Arc<Database>,
    query: &str,
    // Relations that exist only for this statement — a derived table or a CTE
    // whose columns were resolved from its own query. They are not in
    // `database.tables` and must not be put there: describing must not
    // materialise anything.
    derived: &[(String, ScratchFields)],
) -> io::Result<Option<(Vec<(String, DbType)>, bool)>> {
    let stmt = query.trim();
    if stmt.is_empty() {
        return Ok(None);
    }

    // Answered above the engine, so `recognize_query_purpose` never sees it and
    // the arms below could not describe it.
    // Answered above the engine too, and with rows: without an arm here the
    // extended protocol replies `NoData` and then sends `DataRow`s anyway,
    // which every driver reads as a protocol violation.
    #[cfg(feature = "pg_import")]
    if crate::core::migrate::sql::is_import_statement(stmt) {
        return Ok(Some((vec![("import".to_string(), DbType::STRING)], true)));
    }

    // Answered by `handle_builtin_query`, above the engine. Without an arm here
    // `Describe` replied `NoData` and `Execute` sent rows anyway — the same
    // protocol violation the import and `SHOW DATABASES` arms exist to avoid.
    {
        let lower = stmt.to_ascii_lowercase();
        let builtin = !(lower.starts_with("set ")
            || lower.starts_with("show ")
            || lower.starts_with("reset "))
            || recognize_query_purpose(stmt).is_none() && parse_database_statement(stmt).is_none();
        // A SELECT with no FROM, answered above the engine from the same
        // parse that describes it here (`rql::no_from`).
        if recognize_query_purpose(stmt).is_none() {
            if let Some(Ok(select)) = crate::core::rql::no_from::parse(stmt) {
                return Ok(Some((select.columns(), true)));
            }
        }
        // Answered above the engine with one row (B13).
        if parse_index_checkpoint(stmt).is_some() {
            return Ok(Some((vec![("rdb_index_checkpoint".to_string(), DbType::STRING)], true)));
        }
        // Answered above the engine with one row (B18): the same columns
        // `run_index_check` sends.
        if parse_index_check(stmt).is_some() {
            return Ok(Some((
                INDEX_CHECK_COLUMNS.iter().map(|c| (c.to_string(), DbType::STRING)).collect(),
                true,
            )));
        }
        // One row per table (core/verify.rs), the columns `run_verify` sends.
        if parse_verify(stmt).is_some() {
            return Ok(Some((
                crate::core::verify::COLUMNS.iter().map(|c| (c.to_string(), DbType::STRING)).collect(),
                true,
            )));
        }
        if builtin {
            if lower == "select version()" {
                return Ok(Some((vec![("version".to_string(), DbType::STRING)], true)));
            }
            if let Some(key) = lower.strip_prefix("show ") {
                let label: String = key.trim().to_string();
                return Ok(Some((vec![(label, DbType::STRING)], true)));
            }
        }
    }

    #[cfg(feature = "db_branching")]
    match parse_database_statement(stmt) {
        Some(Ok(DatabaseStatement::ListBranches)) => {
            return Ok(Some((
                branch_merge::BRANCH_COLUMNS.iter().map(|(n, t)| (n.to_string(), t.clone())).collect(),
                true,
            )));
        }
        Some(Ok(DatabaseStatement::DiffBranch { .. } | DatabaseStatement::MergeBranch { .. })) => {
            return Ok(Some((
                branch_merge::DIFF_COLUMNS.iter().map(|(n, t)| (n.to_string(), t.clone())).collect(),
                true,
            )));
        }
        _ => {}
    }
    if let Some(Ok(DatabaseStatement::ListEncryption)) = parse_database_statement(stmt) {
        return Ok(Some((ENCRYPTION_COLUMNS.iter().map(|c| (c.to_string(), DbType::STRING)).collect(), true)));
    }
    if let Some(Ok(DatabaseStatement::List)) = parse_database_statement(stmt) {
        return Ok(Some((
            [
                ("database_name", DbType::STRING),
                ("location", DbType::STRING),
                ("tables", DbType::I64),
                ("sessions", DbType::I64),
                ("is_default", DbType::BOOL),
                ("is_current", DbType::BOOL),
            ]
            .map(|(name, ty)| (name.to_string(), ty))
            .to_vec(),
            true,
        )));
    }

    // `EXPLAIN` answers one text column; `pg_notify`'s void is one too.
    if let Some(Ok(_)) = explain::parse_explain(stmt) {
        return Ok(Some((vec![("QUERY PLAN".to_string(), DbType::STRING)], true)));
    }
    if stmt.trim_start().get(..6).is_some_and(|w| w.eq_ignore_ascii_case("SELECT"))
        && let Some(Ok(_)) = notify::parse_notify_statement(stmt)
    {
        return Ok(Some((vec![("pg_notify".to_string(), DbType::STRING)], true)));
    }
    if set_config_call(stmt).is_some() {
        return Ok(Some((vec![("set_config".to_string(), DbType::STRING)], true)));
    }

    let purpose = match recognize_query_purpose(stmt) {
        Some(p) => p,
        None => {
            // A FROM-less list whose scalar subquery reads a catalogue
            // relation (`SELECT (SELECT rolsuper FROM pg_roles WHERE …)`):
            // no statement the engine knows until that relation is built
            // and the subquery answered. It was described as nothing, and
            // the row that followed had no description.
            if crate::core::rql::catalog_views::view_of_statement(stmt).is_some()
                && let Ok(Some(built)) = crate::core::rql::catalog_views::materialize(
                    stmt,
                    database,
                    crate::core::mvcc::transaction::FROZEN_TX,
                    None,
                )
                .await
            {
                let described = if crate::core::rql::catalog_views::view_of_statement(&built.rewritten).is_some() {
                    Ok(None)
                } else {
                    Box::pin(describe_query(database, &built.rewritten)).await
                };
                crate::core::rql::cte::drop_temps(database, &built.temps, crate::core::mvcc::transaction::FROZEN_TX).await;
                if let Ok(Some(described)) = described {
                    return Ok(Some(described));
                }
            }
            return Ok(None);
        }
    };

    // A catalogue view does not exist until the statement runs, so the arms
    // below cannot resolve it and answered `NoData` while `Execute` went on to
    // send rows — the protocol violation described above, and the reason a
    // client could read `information_schema.columns` values but not their
    // names.
    //
    // Described from the column list the view is built with rather than by
    // materialising it, because `Describe` must not have side effects. The
    // select list is then resolved by the *same* function the execute path
    // uses, over a schema equivalent to the one it will resolve against, so
    // the description cannot disagree with the rows that follow it.
    if let Some(view) = crate::core::rql::catalog_views::view_of_statement(stmt) {
        if let QueryPurpose::QueryRows(_) = &purpose {
            if let Some(schema) = crate::core::rql::catalog_views::synthetic_schema(view) {
                if let Ok(parsed) = row_fetch_from_select_query(&purpose, &schema) {
                    // The select list, as a plain table's is described. This
                    // read the fetched fields, which are what the statement
                    // *reads*: `SELECT COUNT(*) AS n FROM pg_class c` was a
                    // column called `oid` (fixed for aggregates alone), `n_live_tup
                    // AS live` kept its column's name, and `n_live_tup +
                    // n_dead_tup AS slots` was described as two columns ahead
                    // of a one-field DataRow, which every driver refuses.
                    let fields = select_list_fields(&parsed, &schema, |f| f.literal_type());
                    if !fields.is_empty() {
                        return Ok(Some((fields, true)));
                    }
                }
            }
        }
    }
    // A statement over more than one catalogue relation, or over one in a
    // join or a derived table (a driver's, as it connects or describes a
    // table): described over the relations built as `Execute` builds them,
    // and dropped again before the answer. Left to the arms below it was
    // `NoData`, and the rows that followed broke the connection ("Received
    // unexpected backend message DataRow").
    if crate::core::rql::catalog_views::view_of_statement(stmt).is_some()
        && let Ok(Some(built)) = crate::core::rql::catalog_views::materialize(
            stmt,
            database,
            crate::core::mvcc::transaction::FROZEN_TX,
            None,
        )
        .await
    {
        // Never again over a text that still names a view: that built it
        // again, and again, until the stack overflowed and the server
        // aborted for every session.
        let described = if crate::core::rql::catalog_views::view_of_statement(&built.rewritten).is_some() {
            Ok(None)
        } else {
            Box::pin(describe_query(database, &built.rewritten)).await
        };
        crate::core::rql::cte::drop_temps(database, &built.temps, crate::core::mvcc::transaction::FROZEN_TX).await;
        if let Ok(Some(described)) = described {
            return Ok(Some(described));
        }
    }

    match &purpose {
        // Statements whose rows belong to no relation. Without an arm here the
        // extended protocol answers `Describe` with `NoData` and then sends
        // `DataRow`s anyway, which every driver reads as a protocol violation —
        // so `SHOW ...` worked under `psql`'s simple query path and failed
        // under any ORM.
        QueryPurpose::Introspect(statement) => {
            return Ok(
                crate::core::introspect::result_fields(statement).map(|fields| {
                    (
                        fields
                            .into_iter()
                            .map(|(name, ty)| {
                                let label: String = name;
                                (label, ty)
                            })
                            .collect(),
                        true,
                    )
                }),
            );
        }
        #[cfg(feature = "kv_cache")]
        QueryPurpose::KvCache(sql) => {
            return Ok(Some((crate::core::kv_cache::sql::result_fields(sql), true)));
        }
        #[cfg(feature = "broker")]
        QueryPurpose::Broker(sql) => {
            return Ok(Some((crate::core::broker::sql::result_fields(sql), true)));
        }
        // One text column of answer lines, named for what they are (it was
        // "replication", whose arm this was copied from).
        QueryPurpose::Ledger(_) => {
            return Ok(Some((vec![("ledger".to_string(), DbType::STRING)], true)));
        }
        QueryPurpose::Replication(sql) => {
            return Ok(Some((
                crate::replication::sql::structured_fields(sql)
                    .unwrap_or_else(crate::replication::sql::result_fields)
                    .into_iter()
                    .map(|(name, ty)| {
                        let label: String = name;
                        (label, ty)
                    })
                    .collect(),
                true,
            )));
        }
        #[cfg(feature = "storage_pools")]
        QueryPurpose::Storage(sql) => {
            return Ok(Some((
                crate::core::storage::sql::structured_fields(sql)
                    .unwrap_or_else(crate::core::storage::sql::result_fields)
                    .into_iter()
                    .map(|(name, ty)| {
                        let label: String = name;
                        (label, ty)
                    })
                    .collect(),
                true,
            )));
        }
        // `SHOW BACKUPS` and `RESTORE` build their columns from the statement,
        // exactly as the three families above do. `BACKUP DATABASE`/`WAL`/
        // `PRUNE` report a count rather than rows, and `result_fields` answers
        // `None` for them — which falls through to `NoData`, which is what they
        // should get.
        #[cfg(feature = "s3_backup")]
        QueryPurpose::Backup(statement) => {
            return Ok(
                crate::core::rql::backup_exec::result_fields(statement).map(|fields| {
                    (
                        fields
                            .into_iter()
                            .map(|(name, ty)| {
                                let label: String = name;
                                (label, ty)
                            })
                            .collect(),
                        true,
                    )
                }),
            );
        }
        QueryPurpose::QueryRows(qr) => {
            if crate::core::rql::join::statement_has_join(&qr.query) {
                // A catalogue view has no entry in `database.tables` — it is
                // materialised into a temp table at *execute* time, which
                // describe must not do. Its column list is fixed and known, so
                // the join is planned against that instead. Without this every
                // join over `pg_class`/`pg_inherits`/`pg_namespace`/`pg_index`
                // described as returning no columns, and the client then read
                // the rows that followed under no resolvable names.
                let schema_of = |name: &str| {
                    if let Some((_, fields)) = derived
                        .iter()
                        .find(|(alias, _)| name.eq_ignore_ascii_case(alias))
                    {
                        return Some(fields.clone());
                    }
                    database.schema_view(name)
                        .map(|t| t.schema().fields.clone())
                        .or_else(|| crate::core::rql::catalog_views::synthetic_schema(name))
                };
                // A WHERE changes no column: one the planner cannot read
                // (an evaluated UUID comparison, as a LATERAL body's outer
                // reference becomes `CAST(NULL AS uuid)` here) is described
                // without it, rather than as rowless.
                let first = crate::core::rql::join::first_branch(&qr.query);
                let planned = crate::core::rql::join::plan_statement(&first, &schema_of).or_else(|e| match without_where(&first) {
                    Some(reduced) => crate::core::rql::join::plan_statement(&reduced, &schema_of),
                    None => Err(e),
                });
                return Ok(
                    match planned {
                        Ok(plan) => Some((
                            join_output_columns(&plan, database)
                                .into_iter()
                                .map(|(name, ty)| {
                                    let label: String = name;
                                    (label, ty)
                                })
                                .collect(),
                            true,
                        )),
                        Err(e) => {
                            // Described as rowless while it runs: the client
                            // then gets rows with no description.
                            log::debug!("a join could not be described: {e}: {}", qr.query);
                            None
                        }
                    },
                );
            }

            // Same reasoning as the join path above: a catalogue view is
            // materialised at execute time and so is absent from
            // `database.tables`, but its column list is fixed and known.
            // Without this a *single-relation* query over one — `SELECT
            // n.nspname FROM pg_namespace n WHERE …` — described as returning
            // nothing, even though the join form had been fixed.
            let view_schema = if database.has_table(&qr.table_name) {
                None
            } else {
                derived
                    .iter()
                    .find(|(alias, _)| qr.table_name.eq_ignore_ascii_case(alias))
                    .map(|(_, fields)| fields.clone())
                    .or_else(|| crate::core::rql::catalog_views::synthetic_schema(&qr.table_name))
            };
            let real_table = database.schema_view(&qr.table_name);
            let table_fields = match (&view_schema, &real_table) {
                (Some(fields), _) => fields.clone(),
                (None, Some(t)) => t.schema().fields.clone(),
                (None, None) => return Ok(None),
            };
            let parsed = match row_fetch_from_select_query(&purpose, &table_fields) {
                Ok(p) => p,
                // The predicate defeated the parser, but a `RowDescription`
                // does not depend on it: which columns come back is decided by
                // the select list and the relation alone. Describing the
                // statement without its `WHERE` answers the only question being
                // asked, and answering it wrongly is not on the table — the
                // columns are the same either way.
                //
                // `WHERE x IN (SELECT …)` is the case this exists for. It runs
                // correctly, and it used to be answered with `NoData`, so every
                // row came back under no resolvable column names.
                Err(_) => match describe_without_predicate(&qr.query) {
                    Some(reduced) => {
                        let purpose =
                            QueryPurpose::QueryRows(crate::core::rql::lexer_s1::QueryRowsData {
                                table_name: qr.table_name.clone(),
                                query: reduced,
                            });
                        match row_fetch_from_select_query(&purpose, &table_fields) {
                            Ok(p) => p,
                            Err(_) => return Ok(None),
                        }
                    }
                    None => return Ok(None),
                },
            };

            let fields = select_list_fields(&parsed, &table_fields, |field| {
                // A catalogue view has no `TableSchema` and no JSON columns, so
                // the field's own type is what it reports.
                match &real_table {
                    Some(t) => reported_type(field, t.schema()),
                    None => field.literal_type(),
                }
            });
            Ok(Some((fields, true)))
        }
        QueryPurpose::InsertRow(ir) => {
            let Some(table) = database.schema_view(&ir.table_name) else {
                return Ok(Some((Vec::new(), false)));
            };
            match crate::core::rql::lexer_ir::returning_columns(&ir.query, &table.schema().fields) {
                Some(Ok(cols)) => {
                    let fields = cols
                        .iter()
                        .map(|f| {
                            let label: String = f.name.clone();
                            (label, reported_type(f, table.schema()))
                        })
                        .collect();
                    Ok(Some((fields, true)))
                }
                _ => Ok(Some((Vec::new(), false))),
            }
        }

        // `UPDATE … RETURNING` and `DELETE … RETURNING` return rows exactly as
        // an `INSERT … RETURNING` does, and had no arm here at all — they fell
        // through to `NoData`. A driver that caches a prepared statement's
        // column list then cached *no columns*, so the returned rows arrived
        // with no resolvable names: right values, nothing able to read them.
        QueryPurpose::UpdateRow(sql) | QueryPurpose::DeleteRow(sql) => {
            // The relation is the token after `UPDATE`, or after `DELETE FROM`.
            let skip = if matches!(&purpose, QueryPurpose::UpdateRow(_)) {
                1
            } else {
                2
            };
            let name = sql
                .split_whitespace()
                .nth(skip)
                .unwrap_or("")
                .trim_matches('"')
                .to_string();
            let Some(table) = database.schema_view(&name) else {
                return Ok(Some((Vec::new(), false)));
            };
            // As the statement's own description reads it (`result_description`).
            let over_join = crate::core::rql::executor::returning_described_over_join(sql, database);
            let sql = over_join.as_deref().unwrap_or(sql);
            match crate::core::rql::lexer_ir::returning_columns(sql, &table.schema().fields) {
                Some(Ok(cols)) => {
                    let fields = cols
                        .iter()
                        .map(|f| {
                            let label: String = f.name.clone();
                            (label, reported_type(f, table.schema()))
                        })
                        .collect();
                    Ok(Some((fields, true)))
                }
                _ => Ok(Some((Vec::new(), false))),
            }
        }
        _ => Ok(Some((Vec::new(), false))),
    }
}

/// A cell of a catalogue result set. `SHOW DATABASES` is answered here rather
/// than by the engine, so it builds its own rows.
enum CatalogCell {
    Text(String),
    Number(u64),
    Flag(bool),
}

fn catalog_row(cells: &[CatalogCell]) -> Row {
    let mut columns: crate::core::row::row::RowColumns =
        smallvec::SmallVec::new();
    for (index, cell) in cells.iter().enumerate() {
        let (bytes, column_type): (Vec<u8>, DbType) = match cell {
            CatalogCell::Text(text) => (text.as_bytes().to_vec(), DbType::STRING),
            CatalogCell::Number(n) => (
                crate::core::value_codec::count_as_bigint(*n).to_le_bytes().to_vec(),
                DbType::I64,
            ),
            CatalogCell::Flag(b) => (vec![u8::from(*b)], DbType::BOOL),
        };
        let mut block = crate::memory_pool::MEMORY_POOL.acquire(bytes.len());
        block.into_slice_mut().copy_from_slice(&bytes);
        columns.push(crate::core::row::row::Column {
            schema_id: crate::core::row::row::schema_id_of(index as u64),
            data: block,
            column_type,
        });
    }
    let length = columns.iter().map(|c| c.data.len()).sum::<usize>();
    Row {
        position: 0,
        columns,
        #[cfg(feature = "enable_long_row")]
        length: length as u64,
        #[cfg(not(feature = "enable_long_row"))]
        length: length as u32,
    }
}

/// Reports a statement failure and poisons an open transaction block.
///
/// PostgreSQL refuses everything after a failure until the block is closed. The
/// poisoning has to happen wherever the error is *reported*, not at one chosen
/// point: a statement can fail at parse, at name resolution, or in the engine,
/// and a path that reports without poisoning lets the block commit with a hole
/// in it.
async fn fail_statement<S>(
    state: &mut SessionState,
    stream: &mut S,
    sqlstate: &str,
    message: &str,
) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    // A value no label of its enum type, which the column's constraint
    // caught: PostgreSQL's 22P02, as a cast of it reports (`user_types`).
    let enum_message;
    let (sqlstate, message) = match crate::core::rql::user_types::violation(message) {
        Some(m) => {
            enum_message = m;
            ("22P02", enum_message.as_str())
        }
        None => (sqlstate, message),
    };
    // A domain's check, in PostgreSQL's words (`domains`): 23514.
    let domain_message;
    let (sqlstate, message) = match crate::core::rql::domains::violation(message) {
        Some(m) => {
            domain_message = m;
            ("23514", domain_message.as_str())
        }
        None => (sqlstate, message),
    };
    // A name that is no column or function, which the engine's readers word
    // their own way: PostgreSQL's 42703 or 42883 (`undefined_names`).
    let diagnosed = undefined_names::subject(message).and_then(|function| {
        let database = state.catalog.get(&state.database_name)?;
        let columns_of = |table: &str| -> Option<Vec<(String, String)>> {
            let view = database.schema_view(table)?;
            let schema = view.schema();
            Some(
                schema
                    .fields
                    .iter()
                    .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
                    .map(|f| {
                        let oid = crate::core::rql::catalog_model::column_type_oid(f, schema);
                        (f.name.clone(), crate::core::rql::catalog_model::format_type(oid, None).unwrap_or_default())
                    })
                    .collect(),
            )
        };
        undefined_names::diagnose(&state.error_text, function.as_ref(), &columns_of)
    });
    let (sqlstate, message) = match &diagnosed {
        Some((code, worded)) => (*code, worded.as_str()),
        None => (sqlstate, message),
    };
    state.statement_failed = true;
    state.error_in_batch = true;
    state.statement_error = Some(message.to_string());
    state.statement_sqlstate = Some(sqlstate.to_string());
    if let Some(t) = state.transaction.as_mut() {
        t.failed = true;
        if let Some(mark) = t.ddl_mark.take() {
            t.database.block_ddl_unmade(t.id, mark, sqlstate);
        }
        // R3 (slice B6): with no savepoint open, the error ends the block
        // now, before it is reported: a deadlock's victim gives its locks and
        // keys back here, so the survivor goes on without waiting for the
        // victim's client to send ROLLBACK. Under a savepoint the block is
        // only failed, as before: ROLLBACK TO revives it, and the family
        // keeps its locks until then (per-savepoint release is v2).
        if t.savepoints.is_empty() {
            let database = t.database.clone();
            // Boxed: held inline its future is ~12 KB, and that made every
            // handler that can report a failure (Parse, Bind, Describe,
            // Execute and each layer under it) as large, copied whole each
            // time one moves. A statement that fails pays one allocation.
            Box::pin(database.block_ddl_abort(t.id)).await;
            t.abort_now();
        }
    }
    // The planning paths report every failure as a syntax error; a pattern the
    // `SIMILAR TO` matcher refuses is PostgreSQL's `2201B` instead.
    // Likewise a LIKE pattern ending in its escape (`22025`) and an ESCAPE
    // clause that is not one character (`22019`).
    let sqlstate = refine_syntax_sqlstate(sqlstate, message);
    // An undefined column in PostgreSQL's words (`error_position::pg_wording`).
    let worded = if sqlstate == "42703" { error_position::pg_wording(&state.error_text, message) } else { None };
    let message = worded.as_deref().unwrap_or(message);
    let position = state.error_base.and_then(|base| error_position::find(&state.error_text, message).map(|p| p + base));
    send_error_response_at(stream, sqlstate, message, position).await
}

/// The code a failure the planning paths report as a syntax error (42601)
/// has by its words: an input error, a regular expression, a refused shape,
/// a name that is no column, function or type. Any other code is kept.
pub(crate) fn refine_syntax_sqlstate<'a>(sqlstate: &'a str, message: &str) -> &'a str {
    if sqlstate != "42601" {
        sqlstate
    } else if crate::core::rql::expr::is_input_error(message) {
        // A constant that is not a value of the type it meets (`n = 'q'`):
        // 22P02, or 22003 past the type's range, as PostgreSQL's input.
        sqlstate_for(message)
    } else if message.starts_with("invalid regular expression") {
        "2201B"
    } else if message.starts_with("LIKE pattern must not end with escape character") {
        "22025"
    } else if message.starts_with("invalid escape string") {
        "22019"
    } else if message.ends_with(" is not supported") {
        // A shape the planner recognised and refuses, such as an aggregate
        // over DISTINCT values inside an expression: feature_not_supported,
        // not a syntax error.
        "0A000"
    } else if message.contains(" is not allowed with ") {
        // A row lock on rows that are not table rows ("FOR UPDATE is not
        // allowed with DISTINCT clause"): PostgreSQL's feature_not_supported.
        "0A000"
    } else if message.contains(" position ")
        && (message.contains("is not in the select list") || message.contains("is not in the UNION"))
    {
        // `GROUP BY 3` or `ORDER BY 3` past the select list:
        // invalid_column_reference, as `sqlstate_for` maps it.
        "42P10"
    } else if message.contains(" types ") && message.ends_with(" cannot be matched") {
        // `CASE types integer and text cannot be matched` — PostgreSQL's
        // datatype_mismatch.
        "42804"
    } else if message.starts_with("missing FROM-clause entry for table") {
        // A qualifier naming no relation of the statement.
        "42P01"
    } else if message == "SELECT DISTINCT ON expressions must match initial ORDER BY expressions"
        || message == "in an aggregate with DISTINCT, ORDER BY expressions must appear in argument list"
    {
        // `invalid_column_reference`, as PostgreSQL reports it.
        "42P10"
    } else if message.starts_with("column reference \"") && message.ends_with("\" is ambiguous") {
        // A bare name more than one relation has.
        "42702"
    } else if (message.starts_with("function ") && message.ends_with(") does not exist"))
        || (message.starts_with("operator does not exist: ") && message.contains("character"))
    {
        // `sum(character)`, `character = boolean`: undefined_function, as
        // PostgreSQL has no such function or operator.
        "42883"
    } else if (message.contains("unknown type '") && message.contains("in a cast"))
        || casts_to_unknown_type(message)
        || (message.starts_with("type \"") && message.ends_with("\" does not exist"))
    {
        "42704"
    } else if (message.ends_with(" not found in schema")
        || message.contains("is neither a column nor a value")
        || (message.starts_with("column \"") && message.ends_with("\" does not exist"))
        // A join's item naming a column its relation does not have
        // ("column 'name' not found in relation 'c'"): the same, where it
        // was a syntax error (42601; SQL Server's 207 is what an
        // application tells a missing column by).
        || (message.starts_with("column '") && message.contains("' not found in relation '")))
        && names_one_identifier(message)
    {
        // A name in the select list, ORDER BY or GROUP BY that is no column
        // ("Column 'nosuch' not found in schema"): undefined_column, not a
        // syntax error. An ORM tells a stale schema by 42703.
        "42703"
    } else {
        sqlstate
    }
}

/// The code pgwire reports for an engine error with `message`, from its
/// words alone: [`sqlstate_for`], an enum label (22P02) or a domain check
/// (23514) as `fail_statement` words them, and [`refine_syntax_sqlstate`].
/// For the native protocol, whose error has no field for a code.
pub(crate) fn sqlstate_of_message(message: &str) -> &'static str {
    if crate::core::rql::user_types::violation(message).is_some() {
        return "22P02";
    }
    if crate::core::rql::domains::violation(message).is_some() {
        return "23514";
    }
    if message.starts_with("Unrecognized query") {
        // The native path's word for text no statement reader takes:
        // PostgreSQL's syntax_error.
        return "42601";
    }
    match sqlstate_for(message) {
        // The planner's own words (an unknown column, a function, a type),
        // which pgwire gets as 42601 from the planning path and refines.
        "XX000" => match refine_syntax_sqlstate("42601", message) {
            "42601" => "XX000",
            refined => refined,
        },
        code => refine_syntax_sqlstate(code, message),
    }
}

/// Whether a select item the reader could not resolve (`Column
/// 'id::nosuchtype' not found`) casts to a type no reader knows: that is
/// PostgreSQL's "type … does not exist" (42704), not a syntax error.
fn casts_to_unknown_type(message: &str) -> bool {
    if !message.ends_with(" not found in schema") {
        return false;
    }
    let Some(start) = message.find('\'') else { return false };
    let Some(end) = message.rfind('\'') else { return false };
    let item = message.get(start + 1..end).unwrap_or("");
    let Some((_, ty)) = item.rsplit_once("::") else { return false };
    let ty = ty.trim();
    !ty.is_empty()
        && ty.chars().all(|c| c.is_alphanumeric() || c == '_' || c == ' ' || c == '(' || c == ')' || c == ',')
        && crate::core::rql::expr::db_type_of_cast(ty).is_none()
}

/// Whether the name an unknown-column message quotes (between its first
/// pair of quotes) is one identifier, `x` or `t.x`, so the message reports a
/// name that is not a column (42703). Anything else it quotes — `id HAVNG
/// id > 1`, `1 WHER id = 1`, `+` — is text the parser could not read: a
/// syntax error, and stays 42601.
fn names_one_identifier(message: &str) -> bool {
    let quoted = ['\'', '"'].iter().find_map(|q| {
        let start = message.find(*q)? + 1;
        let end = start + message[start..].find(*q)?;
        Some(&message[start..end])
    });
    quoted.is_some_and(|name| {
        !name.is_empty()
            && name.split('.').all(|part| {
                let part = part.trim_matches('"');
                part.chars().next().is_some_and(|c| c.is_alphabetic() || c == '_')
                    && part.chars().all(|c| c.is_alphanumeric() || c == '_' || c == '$')
            })
    })
}

/// Answers `IMPORT DATABASE FROM POSTGRES … INTO …`.
///
/// The whole import runs here, on this connection, which is why it is a
/// statement rather than a background job: a migration is something an operator
/// watches finish, and a connection that returns when it is done is the
/// simplest thing that can report what happened.
#[cfg(feature = "pg_import")]
async fn handle_import_statement<S>(
    state: &mut SessionState,
    stream: &mut S,
    stmt: &str,
    omit_description: bool,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // It creates a database and runs its own transactions against it, neither
    // of which an enclosing block can undo. Refusing is honest; accepting would
    // mean a `ROLLBACK` that leaves a whole database behind.
    if state.transaction.is_some() {
        return fail_statement(
            state,
            stream,
            "25001",
            "IMPORT cannot run inside a transaction block: it creates a database, which a \
             ROLLBACK could not take back",
        )
        .await;
    }

    let statement = match crate::core::migrate::sql::parse(stmt) {
        Ok(statement) => statement,
        Err(e) => return fail_statement(state, stream, "42601", &e).await,
    };

    let report = crate::core::migrate::run::import(
        &state.catalog,
        &statement.source,
        &statement.target,
        &statement.options,
    )
    .await;

    match report {
        Ok(report) => {
            // A real import leaves a database that has to be reachable, and
            // roles are per database — one created without an account could not
            // be connected to and there would be no way in to create one.
            if !report.dry_run {
                if let Some(database) = state.catalog.get(&statement.target) {
                    if let Err(e) = seed_roles(&database, &state.auth).await {
                        log::error!(
                            "The import finished but {:?} has no account to log in with: {}",
                            statement.target,
                            e
                        );
                    }
                }
            }

            let lines = report.lines();
            let fields = crate::core::migrate::run::result_fields();
            let rows: Vec<Row> = lines
                .iter()
                .map(|line| catalog_row(&[CatalogCell::Text(line.clone())]))
                .collect();
            let tag = format!("SELECT {}", rows.len());
            send_query_result(
                stream,
                Some(&fields),
                None,
                &rows,
                &[],
                &tag,
                omit_description,
            )
            .await
        }
        Err(e) => fail_statement(state, stream, "58000", &e).await,
    }
}

/// The SQLSTATE for a failed `CREATE DATABASE`.
///
/// Migration tools branch on the code: `42P04` means "already there, carry
/// on", while a name this server will not accept is a different problem and
/// must not be read as that. A valid name that still failed is the server's
/// problem: its directory could not be made, or holds a log recovery refused.
fn create_database_failure_code(exists: bool, name: &str) -> &'static str {
    if exists {
        "42P04"
    } else if crate::core::database::catalog::validate_name(name).is_err() {
        "42602"
    } else {
        "58000"
    }
}

#[cfg(test)]
#[test]
fn create_database_failure_codes() {
    assert_eq!(create_database_failure_code(true, "taken"), "42P04");
    assert_eq!(create_database_failure_code(false, "../escape"), "42602");
    // A refused recovery is not a bad name: a tool told 42602 rewrites the
    // name instead of looking at the server.
    assert_eq!(create_database_failure_code(false, "adoptable"), "58000");
}

/// `SHOW DATABASE ENCRYPTION`'s columns.
const ENCRYPTION_COLUMNS: [&str; 4] = ["database", "mode", "key_provider", "detail"];

/// Who may make or change a customer-controlled database
/// (docs/customer-keys.md §5): a superuser, the server's administrator under
/// a tenancy policy, and then whatever the policy itself requires (the
/// enterprise build: the customer's approval for a change that would give
/// the operator the data).
fn admit_encryption_change(state: &SessionState, database: &str, change: &str, customer: bool) -> Result<(), String> {
    let ctx = crate::core::policy_hooks::SessionContext {
        role: &state.principal.name,
        database: &state.database_name,
        protocol: "pgwire",
        superuser: state.principal.superuser,
    };
    let policy = crate::core::policy_hooks::tenancy();
    if !state.principal.superuser || (crate::core::policy_hooks::installed() && !policy.is_process_admin(&ctx)) {
        return Err("only the server's administrator may set a database's encryption".to_string());
    }
    policy.may_change_encryption(&ctx, database, change, customer)
}

/// The roles of the operator a database that becomes customer-controlled
/// loses: the server's bootstrap role and the administrator running the
/// switch.
#[cfg(feature = "tde")]
fn operator_roles(state: &SessionState) -> Vec<String> {
    let mut roles = vec![state.auth.bootstrap_user.clone()];
    if !roles.contains(&state.principal.name) {
        roles.push(state.principal.name.clone());
    }
    roles
}

/// Refuses a switch to customer-controlled that would leave nobody able to
/// log in once the operator's roles are gone.
#[cfg(feature = "tde")]
async fn lock_out_ready(state: &SessionState, name: &str) -> Result<(), String> {
    let database = state.catalog.get(name).ok_or_else(|| format!("database \"{name}\" does not exist"))?;
    let operator = operator_roles(state);
    let others = crate::auth::all_roles(&database).await.into_iter().any(|r| r.can_login && !operator.contains(&r.name));
    if others {
        Ok(())
    } else {
        Err(format!(
            "database \"{name}\" has no login role of its own: once the operator's roles leave it, nobody could log in. \
             Create its owner's role first"
        ))
    }
}

/// The operator's roles leave a database that became customer-controlled
/// (docs/customer-keys.md §3).
#[cfg(feature = "tde")]
async fn lock_out(state: &SessionState, name: &str) -> Result<(), String> {
    let database = state.catalog.get(name).ok_or_else(|| format!("database \"{name}\" is not open"))?;
    let operator = operator_roles(state);
    let names: Vec<&str> = operator.iter().map(String::as_str).collect();
    crate::auth::remove_roles(&database, &names, state.auth.method).await.map_err(|e| {
        format!("database \"{name}\" is customer-controlled but the operator's roles could not be removed from it: {e}")
    })?;
    log::info!("audit: the operator's roles ({}) left customer-controlled database \"{name}\"", names.join(", "));
    Ok(())
}

/// `ALTER DATABASE name ALTER ROLE role PASSWORD '…'`: the narrow path the
/// operator resets a password by inside a database it is not let into. One
/// statement, run by the server inside `name` on the operator's behalf, as
/// the tenancy policy permits (docs/customer-keys.md §3); audited, and the
/// password never logged.
async fn set_password_inside(
    state: &SessionState,
    name: &str,
    role: &str,
    password: &str,
) -> Result<(), (&'static str, String)> {
    let ctx = crate::core::policy_hooks::SessionContext {
        role: &state.principal.name,
        database: &state.database_name,
        protocol: "pgwire",
        superuser: state.principal.superuser,
    };
    let policy = crate::core::policy_hooks::tenancy();
    if !state.principal.superuser || (crate::core::policy_hooks::installed() && !policy.is_process_admin(&ctx)) {
        return Err(("42501", "only the server's administrator may reset a password this way".to_string()));
    }
    #[cfg(feature = "tde")]
    let customer = state.catalog.is_customer_controlled(name);
    #[cfg(not(feature = "tde"))]
    let customer = false;
    policy.may_set_password(&ctx, name, role, password, customer).map_err(|e| ("42501", e))?;
    let database = state.catalog.get(name).ok_or_else(|| ("3D000", format!("database \"{name}\" is not open")))?;
    let existing = crate::auth::lookup_role(&database, role).await.ok_or_else(|| ("42704", format!("role \"{role}\" does not exist")))?;
    if existing.is_superuser {
        return Err(("42501", format!("role \"{role}\" is a superuser; this path sets only an ordinary role's password")));
    }
    let statement = crate::auth::RoleStatement::AlterPassword {
        name: role.to_string(),
        password: Some(password.to_string()),
    };
    crate::auth::execute_role_statement(&database, statement, state.auth.method).await.map_err(|e| ("58000", e))?;
    log::info!(
        "audit: {} reset the password of role \"{role}\" in database \"{name}\"{}",
        state.principal.name,
        if customer { " with the customer's approval" } else { "" }
    );
    Ok(())
}

/// Answers `CREATE DATABASE`, `DROP DATABASE` and `SHOW DATABASES`.
///
/// These act on the catalogue rather than on the database the session is
/// attached to, which is why they are answered here: the executor is handed one
/// `Database` and cannot see the others.
///
/// A created database is seeded with the bootstrap role immediately: roles are
/// per database, so one created without an account could not be connected to,
/// and there would be no way in to create one.
async fn handle_database_statement<S>(
    state: &mut SessionState,
    stream: &mut S,
    statement: DatabaseStatement,
    omit_description: bool,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    match statement {
        DatabaseStatement::Create {
            name,
            if_not_exists,
            owner,
            encryption,
        } => {
            if if_not_exists && state.catalog.get(&name).is_some() {
                // PostgreSQL has no `IF NOT EXISTS` here, but every migration
                // tool writes it; reporting the no-op the way `CREATE TABLE`
                // does beats failing a script that is already idempotent.
                return send_command_complete(stream, "CREATE DATABASE").await;
            }
            // RD1: the new database starts with the creating role and its
            // `OWNER`, from this session's database, not with every account
            // and verifier of the default database
            // (`roles.create_database_roles = owner`; `all` keeps that).
            let session_db = state.catalog.get(&state.database_name);
            if let (Some(owner), Some(db)) = (&owner, &session_db)
                && db.has_table(crate::auth::ROLE_TABLE)
                && crate::auth::lookup_role(db, owner).await.is_none()
            {
                return fail_statement(state, stream, "42704", &format!("role \"{owner}\" does not exist")).await;
            }
            // An anonymous trust caller (a native or in-process session that
            // named no role: an embedding with no password) administers a
            // database with no roles, and only one. A database it makes from
            // one stays without roles too: seeded with the bootstrap role, it
            // would leave its own creator only what PUBLIC is granted, which
            // under PostgreSQL 15's default cannot even create a table.
            let roleless = encryption.is_none()
                && !state.principal.authenticated
                && state.principal.name.is_empty()
                && match &session_db {
                    Some(db) => crate::auth::all_roles(db).await.is_empty(),
                    None => false,
                };
            let roles = match session_db {
                _ if roleless => None,
                Some(db) if encryption.is_some() => Some((db, owner.clone().into_iter().collect())),
                Some(db) if crate::auth::create_database_roles() == "owner" => {
                    let mut keep = vec![state.principal.name.clone()];
                    keep.extend(owner.clone().filter(|o| *o != state.principal.name));
                    Some((db, keep))
                }
                _ => None,
            };
            if let Some(provider) = &encryption {
                if let Err(e) = admit_encryption_change(state, &name, &format!("create {provider}"), false) {
                    return fail_statement(state, stream, "42501", &e).await;
                }
                // Customer-controlled from the start: it holds its OWNER and
                // no role of the operator's (docs/customer-keys.md §3).
                if owner.is_none() {
                    return fail_statement(
                        state,
                        stream,
                        "42601",
                        "CREATE DATABASE … ENCRYPTION KEY needs an OWNER: the operator's roles are not copied into it",
                    )
                    .await;
                }
            }
            match state.catalog.create_with_options(&name, roles, encryption.as_deref()).await {
                Ok(database) => {
                    // Replicated when the default database is and its
                    // replication carries the catalogue: the catalogue starts
                    // its replication and records the CREATE for the peers
                    // (`DatabaseCatalog::create`). A node replicating its one
                    // database alone keeps this one to itself, and says so.
                    let default_replicates = state
                        .catalog
                        .get(state.catalog.default_name())
                        .is_some_and(|d| d.replication.is_active());
                    if default_replicates && !state.catalog.replicating() {
                        crate::core::notice::push(
                            "WARNING",
                            "01000",
                            format!(
                                "not replicated: database \"{name}\" is this node's alone; this node replicates only \
                                 the default database \"{}\"",
                                state.catalog.default_name()
                            ),
                        );
                    }
                    // No bootstrap role in a customer-controlled database: only its
                    // relations' owner is settled.
                    let seeded = if roleless {
                        Ok(())
                    } else if encryption.is_some() {
                        crate::auth::prepare_owners(&database, owner.as_deref().unwrap_or("")).await;
                        Ok(())
                    } else {
                        seed_roles(&database, &state.auth).await
                    };
                    if let Err(e) = seeded {
                        // The database exists but nobody can log into it, which
                        // is worse than not having created it.
                        let _ = state
                            .catalog
                            .drop_database(&name, &state.database_name)
                            .await;
                        fail_statement(state, stream, "58000", &e).await
                    } else {
                        send_command_complete(stream, "CREATE DATABASE").await
                    }
                }
                Err(e) => {
                    let exists = state.catalog.get(&name).is_some();
                    let sqlstate = create_database_failure_code(exists, &name);
                    fail_statement(state, stream, sqlstate, &e).await
                }
            }
        }
        DatabaseStatement::List => {
            // Strict tenant mode: a tenant sees its own database, and no
            // server path (T3).
            let ctx = crate::core::policy_hooks::SessionContext {
                role: &state.principal.name,
                database: &state.database_name,
                protocol: "pgwire",
                superuser: state.principal.superuser,
            };
            let policy = crate::core::policy_hooks::tenancy();
            let admin = policy.is_process_admin(&ctx);
            let listing: Vec<_> = state
                .catalog
                .listing()
                .into_iter()
                .filter(|e| policy.may_see_database(&ctx, &e.name))
                .map(|mut e| {
                    if !admin && crate::core::policy_hooks::installed() {
                        e.location = String::new();
                    }
                    e
                })
                .collect();
            let current = state.database_name.clone();
            let fields = vec![
                ("database_name".to_string(), DbType::STRING),
                ("location".to_string(), DbType::STRING),
                ("tables".to_string(), DbType::I64),
                ("sessions".to_string(), DbType::I64),
                ("is_default".to_string(), DbType::BOOL),
                ("is_current".to_string(), DbType::BOOL),
            ];
            let rows: Vec<Row> = listing
                .iter()
                .map(|entry| {
                    catalog_row(&[
                        CatalogCell::Text(entry.name.clone()),
                        CatalogCell::Text(entry.location.clone()),
                        CatalogCell::Number(entry.tables),
                        CatalogCell::Number(entry.sessions),
                        CatalogCell::Flag(entry.is_default),
                        CatalogCell::Flag(entry.name == current),
                    ])
                })
                .collect();
            let tag = format!("SELECT {}", rows.len());
            send_query_result(
                stream,
                Some(&fields),
                None,
                &rows,
                &[],
                &tag,
                omit_description,
            )
            .await
        }
        DatabaseStatement::AlterEncryption { name, to } => {
            let change = match &to {
                crate::core::database::catalog::EncryptionChange::Key(uri) => format!("key {uri}"),
                crate::core::database::catalog::EncryptionChange::None => "none".to_string(),
                crate::core::database::catalog::EncryptionChange::Rotate => "rotate".to_string(),
                crate::core::database::catalog::EncryptionChange::Reopen => "reopen".to_string(),
            };
            #[cfg(feature = "tde")]
            let customer = state.catalog.is_customer_controlled(&name);
            #[cfg(not(feature = "tde"))]
            let customer = false;
            if let Err(e) = admit_encryption_change(state, &name, &change, customer) {
                return fail_statement(state, stream, "42501", &e).await;
            }
            #[cfg(feature = "tde")]
            {
                let to_customer = !customer && matches!(to, crate::core::database::catalog::EncryptionChange::Key(_));
                if to_customer && let Err(e) = lock_out_ready(state, &name).await {
                    return fail_statement(state, stream, "55000", &e).await;
                }
                let current = state.database_name.clone();
                match state.catalog.alter_encryption(&name, &current, to).await {
                    Ok(done) => {
                        if to_customer && let Err(e) = lock_out(state, &name).await {
                            return fail_statement(state, stream, "58000", &e).await;
                        }
                        crate::core::notice::push("NOTICE", "00000", done);
                        send_command_complete(stream, "ALTER DATABASE").await
                    }
                    Err(e) => fail_statement(state, stream, "55006", &e).await,
                }
            }
            #[cfg(not(feature = "tde"))]
            {
                let _ = to;
                fail_statement(state, stream, "0A000", "customer-held keys are not built into this server (feature tde)").await
            }
        }
        DatabaseStatement::AlterRolePassword { name, role, password } => {
            match set_password_inside(state, &name, &role, &password).await {
                Ok(()) => send_command_complete(stream, "ALTER ROLE").await,
                Err((code, e)) => fail_statement(state, stream, code, &e).await,
            }
        }
        DatabaseStatement::ListEncryption => {
            let ctx = crate::core::policy_hooks::SessionContext {
                role: &state.principal.name,
                database: &state.database_name,
                protocol: "pgwire",
                superuser: state.principal.superuser,
            };
            let policy = crate::core::policy_hooks::tenancy();
            #[cfg(feature = "tde")]
            let listing = state.catalog.encryption_listing();
            #[cfg(not(feature = "tde"))]
            let listing: Vec<crate::core::database::catalog::EncryptionListing> = Vec::new();
            let fields: Vec<(String, DbType)> =
                ENCRYPTION_COLUMNS.iter().map(|c| (c.to_string(), DbType::STRING)).collect();
            let rows: Vec<Row> = listing
                .into_iter()
                .filter(|e| policy.may_see_database(&ctx, &e.database))
                .map(|e| {
                    catalog_row(&[
                        CatalogCell::Text(e.database),
                        CatalogCell::Text(e.mode.to_string()),
                        CatalogCell::Text(e.provider),
                        CatalogCell::Text(e.detail),
                    ])
                })
                .collect();
            let tag = format!("SELECT {}", rows.len());
            send_query_result(stream, Some(&fields), None, &rows, &[], &tag, omit_description).await
        }
        DatabaseStatement::Drop { name, if_exists } => {
            if if_exists && state.catalog.get(&name).is_none() {
                return send_command_complete(stream, "DROP DATABASE").await;
            }
            let current = state.database_name.clone();
            match state.catalog.drop_database(&name, &current).await {
                Ok(()) => send_command_complete(stream, "DROP DATABASE").await,
                Err(e) => fail_statement(state, stream, "55006", &e).await,
            }
        }
        #[cfg(feature = "db_branching")]
        branch => handle_branch_statement(state, stream, branch, omit_description).await,
    }
}

/// `CREATE BRANCH` and the rest (`docs/branching.md`): the catalogue's
/// side of branching, and the merge's.
#[cfg(feature = "db_branching")]
async fn handle_branch_statement<S>(
    state: &mut SessionState,
    stream: &mut S,
    statement: DatabaseStatement,
    omit_description: bool,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let current = state.database_name.clone();
    let not_branch_code = |e: &str| if e.contains("is not a branch") { "42704" } else { "55006" };
    match statement {
        DatabaseStatement::CreateBranch {
            name,
            from,
            options,
            template,
        } => {
            let tag = if template { "CREATE DATABASE" } else { "CREATE BRANCH" };
            let source = from.unwrap_or_else(|| current.clone());
            match state.catalog.create_branch(&name, &source, &options).await {
                Ok((database, meta)) => {
                    if state.catalog.all().iter().any(|d| d.replication.is_active()) {
                        crate::core::notice::push(
                            "WARNING",
                            "01000",
                            format!("not replicated: branch \"{name}\" is this node's alone"),
                        );
                    }
                    crate::core::notice::push(
                        "NOTICE",
                        "00000",
                        format!(
                            "branch \"{name}\" of \"{}\" made by {} at LSN {}{}",
                            meta.parent,
                            meta.method,
                            meta.parent_lsn,
                            if meta.has_base { ", with a merge base" } else { "" }
                        ),
                    );
                    // Its roles came with its data; the bootstrap account is
                    // made only where the parent had none.
                    if let Err(e) = seed_roles(&database, &state.auth).await {
                        crate::core::notice::push(
                            "WARNING",
                            "01000",
                            format!("branch \"{name}\" was made but its accounts could not be checked: {e}"),
                        );
                    }
                    send_command_complete(stream, tag).await
                }
                Err(e) => {
                    let exists = state.catalog.get(&name).is_some();
                    let code = if exists {
                        "42P04"
                    } else if crate::core::database::catalog::validate_name(&name).is_err() {
                        "42602"
                    } else if state.catalog.get(&source).is_none() {
                        "3D000"
                    } else if e.contains("not enough space") {
                        "53100"
                    } else {
                        "58000"
                    };
                    fail_statement(state, stream, code, &e).await
                }
            }
        }
        DatabaseStatement::DropBranch { name, if_exists } => {
            if if_exists && state.catalog.get(&name).is_none() {
                return send_command_complete(stream, "DROP BRANCH").await;
            }
            let meta = state.catalog.branch_meta(&name);
            match state.catalog.drop_branch(&name, &current).await {
                Ok(()) => {
                    if let Some(meta) = meta
                        && let Some(parent) = state.catalog.get(&meta.parent)
                    {
                        branch_merge::forget_keys(parent, &meta.merge_id(&name)).await;
                    }
                    send_command_complete(stream, "DROP BRANCH").await
                }
                Err(e) => fail_statement(state, stream, not_branch_code(&e), &e).await,
            }
        }
        DatabaseStatement::ResetBranch { name } => match state.catalog.reset_branch(&name, &current).await {
            Ok(_) => send_command_complete(stream, "RESET BRANCH").await,
            Err(e) => fail_statement(state, stream, not_branch_code(&e), &e).await,
        },
        DatabaseStatement::PromoteBranch { name } => match state.catalog.promote_branch(&name, &current).await {
            Ok(parent) => {
                crate::core::notice::push(
                    "NOTICE",
                    "00000",
                    format!(
                        "\"{name}\" is now \"{parent}\"; the previous \"{parent}\" is kept as branch \"{name}\""
                    ),
                );
                send_command_complete(stream, "PROMOTE BRANCH").await
            }
            Err(e) => fail_statement(state, stream, not_branch_code(&e), &e).await,
        },
        DatabaseStatement::ListBranches => {
            let fields: Vec<(String, DbType)> = branch_merge::BRANCH_COLUMNS
                .iter()
                .map(|(n, t)| (n.to_string(), t.clone()))
                .collect();
            let rfc = |t: u64| crate::core::backup::timeutil::format_rfc3339(t);
            let rows: Vec<Row> = state
                .catalog
                .branches()
                .iter()
                .map(|b| {
                    catalog_row(&[
                        CatalogCell::Text(b.name.clone()),
                        CatalogCell::Text(b.meta.parent.clone()),
                        CatalogCell::Flag(b.parent_exists),
                        CatalogCell::Text(b.meta.point.clone()),
                        CatalogCell::Number(b.meta.parent_lsn),
                        CatalogCell::Text(b.meta.method.clone()),
                        CatalogCell::Text(rfc(b.meta.created_at)),
                        CatalogCell::Text(b.meta.merged_at.map(rfc).unwrap_or_default()),
                        CatalogCell::Number(b.meta.bytes),
                        CatalogCell::Number(b.base_bytes.unwrap_or(0)),
                        CatalogCell::Number(b.sessions),
                        CatalogCell::Number(b.depth),
                        CatalogCell::Text(b.path.clone()),
                        CatalogCell::Number(b.children),
                        CatalogCell::Text(b.meta.via.join(", ")),
                    ])
                })
                .collect();
            let tag = format!("SELECT {}", rows.len());
            send_query_result(stream, Some(&fields), None, &rows, &[], &tag, omit_description).await
        }
        DatabaseStatement::DiffBranch { name, into } => {
            let catalog = state.catalog.clone();
            match branch_merge::run(&catalog, &name, into.as_deref(), None, &state.principal.name).await {
                Ok(diff) => send_diff(stream, &diff, omit_description).await,
                Err((code, e)) => fail_statement(state, stream, code, &e).await,
            }
        }
        DatabaseStatement::MergeBranch {
            name,
            into,
            policy,
            allow_drop,
        } => {
            let catalog = state.catalog.clone();
            match branch_merge::run(&catalog, &name, into.as_deref(), Some((policy, allow_drop)), &state.principal.name).await {
                Ok(diff) => send_diff(stream, &diff, omit_description).await,
                Err((code, e)) => fail_statement(state, stream, code, &e).await,
            }
        }
        DatabaseStatement::Create { .. }
        | DatabaseStatement::Drop { .. }
        | DatabaseStatement::List
        | DatabaseStatement::AlterEncryption { .. }
        | DatabaseStatement::AlterRolePassword { .. }
        | DatabaseStatement::ListEncryption => {
            unreachable!("answered by handle_database_statement")
        }
    }
}

/// The rows of `SHOW BRANCH DIFF` and `MERGE BRANCH`.
#[cfg(feature = "db_branching")]
async fn send_diff<S>(stream: &mut S, diff: &[branch_merge::DiffRow], omit_description: bool) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let fields: Vec<(String, DbType)> = branch_merge::DIFF_COLUMNS
        .iter()
        .map(|(n, t)| (n.to_string(), t.clone()))
        .collect();
    let rows: Vec<Row> = diff
        .iter()
        .map(|d| {
            catalog_row(&[
                CatalogCell::Text(d.table.clone()),
                CatalogCell::Text(d.change.to_string()),
                CatalogCell::Number(d.inserts),
                CatalogCell::Number(d.updates),
                CatalogCell::Number(d.deletes),
                CatalogCell::Number(d.conflicts),
                CatalogCell::Text(d.detail.clone()),
            ])
        })
        .collect();
    let tag = format!("SELECT {}", rows.len());
    send_query_result(stream, Some(&fields), None, &rows, &[], &tag, omit_description).await
}

/// Runs one statement and records what it cost.
///
/// The wrapper rather than [`execute_single_statement`] itself, because that
/// function returns early on several refusals — a `LOCK TABLE` outside a block,
/// a CTE it cannot materialise — and a statement that was refused is exactly
/// the one someone reading `SHOW QUERIES` is looking for. Both protocols enter
/// here: the simple query loop and the extended protocol's `Execute`.
/// Runs one statement under this session's cancel signal.
///
/// The signal is established here, around the whole of the work — above the
/// statistics machinery and outside every one of its exits. That placement is
/// deliberate: statement recording can be off at build time *or* switched off
/// live, and scoping the signal inside the recorded path would mean turning
/// statement statistics off silently stopped enforcing `statement_timeout`.
/// An operator turning off an observability feature must not disarm a safety
/// one.
async fn execute_recorded<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    stmt: &str,
    result_formats: &[i16],
    omit_description: bool,
    prepared: Option<PreparedRun>,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // Whether this statement failed belongs to this statement, from its
    // first step: a `DROP TABLE` deferred to its block's end answers before
    // `execute_recorded_inner` (which resets it too), so a flag left by the
    // previous statement stood, and a batch after any failed statement
    // (`DROP TABLE t; SELECT 1`) stopped after the drop, its later
    // statements dropped without a reply.
    state.statement_failed = false;
    state.statement_error = None;
    state.statement_sqlstate = None;
    // What an error's position counts in (`error_position`).
    state.error_text.clear();
    // A partitioned parent is dropped with its partitions
    // (`declared_partition_statements::widen_drop`): here, before the
    // block path defers the drop.
    let widened_drop = if state.partition_internal {
        None
    } else {
        Box::pin(declared_partition_statements::widen_drop(database, state, stmt)).await
    };
    let stmt = widened_drop.as_deref().unwrap_or(stmt);
    state.error_text.push_str(stmt);
    // No client statement reaches the engine's catalogues, on any path a
    // statement takes from here (a block's deferred DROP included).
    if let Some((code, message)) = catalogue_guard(state, stmt) {
        return fail_statement(state, stream, code, &message).await;
    }
    // Encrypted columns (`column_crypto`): the client's text, before any
    // pass rewrites it, may not compute on one.
    if let Err(e) = crate::core::column_crypto::guard(database, stmt) {
        let code = sqlstate_for(&e);
        let message = match e.split_once(": ") {
            Some((c, rest)) if c.len() == 5 && c.bytes().all(|b| b.is_ascii_alphanumeric()) => rest,
            _ => e.as_str(),
        };
        return fail_statement(state, stream, code, message).await;
    }
    // Counted as running until it returns, so the idle trimmer
    // (`idle_trim`) never walks the heap under a statement.
    let _running = crate::idle_trim::statement();
    // Zero means no limit, as it does in PostgreSQL, so it produces no
    // deadline rather than one that has already passed.
    let deadline = state
        .statement_timeout_ms
        .filter(|ms| *ms > 0)
        .map(|ms| std::time::Instant::now() + std::time::Duration::from_millis(ms));
    // The scan asks this per batch, in the same place it checks the deadline.
    // An autocommit statement's reply ends after its owner has released its
    // locks (see `ReplyHold`): held on the signal, drained below once the
    // signal's scope, and with it the owner's, has ended.
    let holds_reply = state.transaction.is_none();
    let cancel = {
        let mut base = crate::core::cancel::StatementCancel::new(deadline)
            .with_lock_timeout(state.lock_timeout_ms.unwrap_or(0));
        if let Some(bytes) = state.statement_memory {
            base = base.with_memory_budget(bytes);
        }
        if holds_reply {
            base = base.holding_reply();
        }
        match PEER_WATCH.try_with(|w| w.clone()).ok().flatten() {
            Some(watch) => {
                std::sync::Arc::new(base.watching(Box::new(move || watch.gone())))
            }
            // A native session's statement: its rastcp connection's probe.
            None => match native_peer_watch() {
                Some(gone) => std::sync::Arc::new(base.watching(gone)),
                None => std::sync::Arc::new(base),
            },
        }
    };

    // Published for the length of the statement, so a CancelRequest finds
    // *this* statement's signal and nothing else. The guard clears the slot on
    // every way out — including this future being dropped — and only if the
    // slot still holds this statement, so a cancel that arrives late trips a
    // signal no one reads instead of stopping the next statement. Set here,
    // above the query-stats paths, for the reason the scope below is.
    let _published = SESSION_CANCEL
        .try_with(|session| {
            session.statement_started(stmt);
            session.publish(cancel.clone())
        })
        .ok();

    // The statement is **not** dropped when the client goes: it is asked to
    // stop, and unwinds through the ordinary scan-error path. Dropping it would
    // cancel at an await point with none of its cleanup done — a CTE's
    // temporary tables never dropped, an autocommit transaction left
    // `InProgress` holding back reclamation.
    //
    // Notices the engine raises for this statement are collected here and
    // sent ahead of its `CommandComplete` (see `send_command_complete`).
    //
    // One lock owner for the whole statement and everything it runs (CTE and
    // derived bodies, catalog relations and their drops, subqueries, the
    // engine's attempts): the open block's root, or for an autocommit
    // statement its owner O, begun the first time something asks for it and
    // ended (its locks released) as this statement's future ends, on every way
    // out (docs/persistent-indexes.md §7 Owner, Q1). Each arm builds its own
    // future so the statement's is stored once.
    let block_root = state.transaction.as_ref().map(|t| t.id);
    let (transactions, row_locks) = (database.transactions.clone(), database.row_locks.clone());
    let signal = cancel.clone();
    let trace_partitions = state.partition_trace;
    // `now()` is the open block's start, or this statement's under
    // autocommit; `statement_timestamp()` is the message's: PostgreSQL
    // stamps the Query or Execute that carried the statement, so the
    // statements of one multi-statement Query share it, and a block begun in
    // one began then (`statement_clock`).
    let clock = crate::core::statement_clock::StatementClock {
        transaction_us: state.transaction.as_ref().map_or(state.message_us, |t| t.started_us),
        statement_us: state.message_us,
    };
    let result = crate::core::statement_clock::scope(clock, crate::core::cancel::STATEMENT_CANCEL
        .scope(cancel, async {
            match block_root {
                Some(root) => {
                    // A block's DDL gives its ACCESS EXCLUSIVE back at its
                    // end (finding L5): see `executor::BlockDdl`.
                    let ddl = crate::core::rql::executor::BlockDdl::begin(database, root, stmt);
                    // A block's CREATE TABLE and ALTER TABLE roll back with it
                    // (`database::block_ddl`): its tables kept aside first,
                    // under the lock the statement takes, which the block
                    // then keeps to its end.
                    let mut transactional = false;
                    let result = crate::core::mvcc::owner::under(
                        &transactions,
                        root,
                        crate::core::mvcc::owner::OwnerKind::Block,
                        crate::core::notice::collect_with(trace_partitions, async {
                            // A read-only block refuses the statement (25006)
                            // before it runs: nothing to keep aside or lock.
                            let read_only = state.transaction.as_ref().is_some_and(|t| t.read_only);
                            // A DROP TABLE runs at the block's commit, so a
                            // ROLLBACK keeps the table (`deferred_drops`).
                            if ddl.is_some() && !read_only && !state.view_internal {
                                // Views, sequences and triggers first: a
                                // deferred DROP never reaches the statement
                                // path's guards (`catalog_guards`).
                                match Box::pin(catalog_guards(database, state, stream, stmt)).await {
                                    Ok(true) => return Ok(()),
                                    Ok(false) => {}
                                    Err(e) => return Err(e),
                                }
                            }
                            if ddl.is_some() && !read_only {
                                // A temporary table under its real name
                                // (`temp_tables::rewrite`): checked as the
                                // session's name, it was 42P01, so no block
                                // could drop one (MySQL's multi-table DELETE
                                // keeps its keys in one).
                                let temp_named = temp_tables::rewrite(&state.temp_tables, stmt);
                                match deferred_drops(database, root, temp_named.as_deref().unwrap_or(stmt)) {
                                    Some(Err((code, message))) => return fail_statement(state, stream, code, &message).await,
                                    Some(Ok(drops)) => {
                                        if let Err(e) = database.block_drop_defer(root, drops).await {
                                            return fail_statement(state, stream, sqlstate_for(&e), &e).await;
                                        }
                                        transactional = true;
                                        return send_command_complete(stream, "DROP TABLE").await;
                                    }
                                    None => {}
                                }
                                // A table created under a name the block's
                                // pending drop holds: the dropped table is
                                // set aside under a hidden name, which its
                                // drop then takes, so a ROLLBACK can still
                                // bring it back (`block_ddl::set_aside`).
                                if let Some(name) = created_over_pending_drop(database, root, stmt) {
                                    // Boxed: `set_aside` renames a table,
                                    // and its future (12 KB) held inline
                                    // made every statement's 13 KB, in a
                                    // block or not, which is copied whole
                                    // each time a layer above wraps it:
                                    // about 40 KB of copying a statement.
                                    if let Err(e) = Box::pin(crate::core::database::block_ddl::set_aside(database, root, &name)).await {
                                        return fail_statement(state, stream, sqlstate_for(&e), &e).await;
                                    }
                                }
                            }
                            if ddl.is_some() && !read_only {
                                let mark = database.block_ddl_len(root);
                                match database.block_ddl_prepare(root, stmt).await {
                                    Ok(t) => transactional = t,
                                    // Its lock wait's own outcome where it has
                                    // one (a deadlock victim is 40P01, a lock
                                    // timeout 55P03): a client retries on
                                    // those. 55000 for a copy that failed.
                                    Err(e) => {
                                        let code = match sqlstate_for(&e) {
                                            "XX000" => "55000",
                                            code => code,
                                        };
                                        return fail_statement(state, stream, code, &e).await;
                                    }
                                }
                                if let Some(t) = state.transaction.as_mut() {
                                    t.ddl_mark = Some(mark);
                                }
                            }
                            let result = execute_recorded_inner(
                                database,
                                state,
                                stream,
                                stmt,
                                result_formats,
                                omit_description,
                                prepared,
                            )
                            .await;
                            if let Some(t) = state.transaction.as_mut() {
                                t.ddl_mark = None;
                            }
                            // DDL a statement ran for this one is the block's
                            // too (`run_internal_ddl`).
                            if std::mem::take(&mut state.kept_ddl_locks) {
                                transactional = true;
                            }
                            result
                        }),
                    )
                    .await;
                    if let Some(ddl) = ddl
                        && !transactional
                    {
                        ddl.end(database);
                    }
                    result
                }
                None => {
                    #[cfg(not(any(test, feature = "test_tokens")))]
                    let inner = execute_recorded_inner(
                        database,
                        state,
                        stream,
                        stmt,
                        result_formats,
                        omit_description,
                        prepared,
                    );
                    // Inside O's scope, a test hook can widen the window
                    // between the statement's end and its locks' release.
                    #[cfg(any(test, feature = "test_tokens"))]
                    let inner = async {
                        let result = execute_recorded_inner(
                            database,
                            state,
                            stream,
                            stmt,
                            result_formats,
                            omit_description,
                            prepared,
                        )
                        .await;
                        if let Some(delay) = test_release_delay(stmt) {
                            tokio::time::sleep(delay).await;
                        }
                        result
                    };
                    crate::core::mvcc::owner::statement(
                        &transactions,
                        &row_locks,
                        crate::core::mvcc::owner::OwnerKind::Statement,
                        crate::core::notice::collect_with(trace_partitions, inner),
                    )
                    .await
                }
            }
        }))
        .await;
    // O's scope has ended, so its locks are released: now the reply's end.
    if let Some(hold) = signal.held_reply() {
        let held = std::mem::take(&mut *hold.lock());
        if !held.bytes.is_empty() {
            stream.write_all(&held.bytes).await?;
            if held.error {
                stream.flush().await?;
            }
        }
    }
    // A branch records the schema changes it makes, for a merge to replay
    // (`branch::note_ddl`). Inside a block, kept until the block commits.
    // What a `DO` block or an `EXECUTE` ran is recorded in its place.
    let ran_for_it = std::mem::take(&mut state.branch_ddl);
    #[cfg(feature = "db_branching")]
    if result.is_ok()
        && !state.statement_failed
        && let Some(dir) = &database.location
    {
        let block = state.transaction.as_ref().map(|t| t.id);
        if crate::core::database::catalog::branch::is_recorded_ddl(stmt) {
            crate::core::database::catalog::branch::note_ddl(dir, block, stmt);
        }
        for ddl in &ran_for_it {
            crate::core::database::catalog::branch::note_ddl(dir, block, ddl);
        }
    }
    #[cfg(not(feature = "db_branching"))]
    drop(ran_for_it);
    // An error reported outside a statement (a Parse's) has no text here to
    // point into, rather than the last statement's.
    state.error_text.clear();
    result
}

/// Runs a prepared statement's execution from its cached parse when it has
/// one, and otherwise by its text, watching the text path while it learns
/// whether it can have one. See [`PreparedSelect`].
/// Whose learned parse a watched execution reads and teaches.
enum Watched<'k> {
    /// A prepared statement, by name; its text has `$n` placeholders.
    Named(&'k str),
    /// A simple-query statement, by its template ([`text_template`]).
    Text(StdArc<str>),
}

/// A simple-query statement's learned parse, and the schema-generation
/// counter of the database it was learned in: a session can change database
/// (MySQL's `USE`, SQL Server's `USE`), and two databases' generations are
/// counters that can coincide. Held weakly, so the counter's allocation
/// outlives a dropped database while this names it, and no later database's
/// counter can take its address.
struct TextShape {
    generations: std::sync::Weak<cacheguard::CacheGuard<std::sync::atomic::AtomicU64>>,
    prepared: PreparedSelect,
}

/// Watched executions a statement gets to yield a template (`Retry`).
const DERIVE_TRIES: u8 = 8;

/// Most simple-query templates a session keeps learned parses for; past it
/// they are forgotten together, and learned again as they recur.
const TEXT_SHAPES: usize = 128;

/// The learned-parse state `key` names, and the text its rules read (the
/// statement with its values as `$n`). `create` makes a text entry that
/// does not exist yet.
fn watched_slot<'s>(
    state: &'s mut SessionState,
    database: &Arc<Database>,
    key: &Watched<'_>,
    create: bool,
) -> Option<(&'s mut PreparedSelect, StdArc<str>)> {
    match key {
        Watched::Named(name) => state.statements.get_mut(*name).map(|info| (&mut info.prepared, info.sql.clone())),
        Watched::Text(template) if create => {
            Some((text_shape_slot(&mut state.text_shapes, database, template), template.clone()))
        }
        Watched::Text(template) => {
            let shape = state.text_shapes.get_mut(template)?;
            if !std::ptr::eq(shape.generations.as_ptr(), StdArc::as_ptr(&database.schema_generation)) {
                *shape = TextShape {
                    generations: StdArc::downgrade(&database.schema_generation),
                    prepared: PreparedSelect::Unknown,
                };
            }
            Some((&mut shape.prepared, template.clone()))
        }
    }
}

/// `template`'s learned state in `shapes`, made if it is new, and started
/// over if it was learned in another database. Past [`TEXT_SHAPES`]
/// templates, every one is forgotten.
fn text_shape_slot<'m>(
    shapes: &'m mut HashMap<StdArc<str>, TextShape>,
    database: &Arc<Database>,
    template: &str,
) -> &'m mut PreparedSelect {
    // Looked up by the text, so the key is made only for a template not seen
    // before: the native path runs a learned template without copying its
    // text into a key every time.
    if !shapes.contains_key(template) {
        if shapes.len() >= TEXT_SHAPES {
            shapes.clear();
        }
        shapes.insert(
            template.into(),
            TextShape { generations: StdArc::downgrade(&database.schema_generation), prepared: PreparedSelect::Unknown },
        );
    }
    let shape = shapes.get_mut(template).expect("the template's entry was made above");
    if !std::ptr::eq(shape.generations.as_ptr(), StdArc::as_ptr(&database.schema_generation)) {
        *shape = TextShape {
            generations: StdArc::downgrade(&database.schema_generation),
            prepared: PreparedSelect::Unknown,
        };
    }
    &mut shape.prepared
}

/// A simple-query `SELECT` as a template and its values: each number or
/// string literal of the `WHERE` clause that a prepared statement's value
/// could stand for (an unsigned number of digits and one point, or a
/// single-quoted string with no quote or backslash in it,
/// `prepared::literal_class`) becomes `$1`, `$2`, … in order, and the rest
/// of the text is kept as written. `None` for anything else, which runs as
/// text with nothing learned.
///
/// What may be learned from the template is decided as for a prepared
/// statement, by the same rules on the same text (`compared_columns`, the
/// two verifying executions): this only says which literals are the values.
/// A literal outside the `WHERE` clause (a select list's, a `LIMIT`) stays
/// in the template, so another value is another template.
fn text_template(stmt: &str) -> Option<(String, Vec<String>)> {
    let text = stmt.trim();
    let first = text.split(|c: char| !c.is_ascii_alphabetic()).next()?;
    if !first.eq_ignore_ascii_case("SELECT") || text.contains('$') {
        return None;
    }
    let b = text.as_bytes();
    let mut out = String::with_capacity(text.len() + 8);
    let mut literals = Vec::new();
    let mut i = 0usize;
    let mut copied = 0usize;
    let mut depth = 0i32;
    // Inside the top-level `WHERE` clause.
    let mut in_where = false;
    // The filter's grouping parentheses, as `value_free_shape` reads them: a
    // literal inside one is a value of the filter like one outside.
    // Per open parenthesis: 1 for such a group, 2 for a plain list of the
    // filter's values (`column IN (1, 2, 3)`, not after `NOT`), 0 otherwise.
    // A list's literals are values too, and it must hold nothing else
    // (`dirty_list`): a list with a name, an expression or a signed number
    // in it is read by what it holds, and its statement runs as text.
    let mut groups: smallvec::SmallVec<[u8; 8]> = smallvec::SmallVec::new();
    let mut before = BeforeParen::Other;
    let mut grouped_literal = false;
    let mut nested_select = false;
    let mut word_was_not = false;
    let mut dirty_list = false;
    let ident = |c: u8| c.is_ascii_alphanumeric() || c == b'_';
    while i < b.len() {
        let in_list = groups.last() == Some(&2);
        if !b[i].is_ascii_whitespace() && b[i] != b'(' && !(b[i].is_ascii_alphabetic() || b[i] == b'_') {
            before = BeforeParen::Other;
            word_was_not = false;
            // Between a list's values: commas only.
            if in_list && !matches!(b[i], b',' | b')' | b'\'') && !b[i].is_ascii_digit() {
                dirty_list = true;
            }
        }
        // Whether a literal here is one of the filter's values.
        let in_filter = in_where && (depth == 0 || matches!(groups.last(), Some(1 | 2)));
        match b[i] {
            // Comments: an engine reading the text strips them, and a quote
            // in one must not start a string here.
            b'-' if b.get(i + 1) == Some(&b'-') => return None,
            b'/' if b.get(i + 1) == Some(&b'*') => return None,
            b'(' => {
                let within = depth == 0 || groups.last() == Some(&1);
                if in_list {
                    dirty_list = true;
                }
                groups.push(match before {
                    BeforeParen::Connective | BeforeParen::Open if in_where && within => 1,
                    BeforeParen::List if in_where && within => 2,
                    _ => 0,
                });
                before = BeforeParen::Open;
                depth += 1;
                i += 1;
            }
            b')' => {
                groups.pop();
                depth -= 1;
                i += 1;
            }
            b'"' => {
                i += 1;
                while i < b.len() && b[i] != b'"' {
                    i += 1;
                }
                i += 1;
            }
            b'\'' => {
                let start = i;
                i += 1;
                let mut plain = true;
                loop {
                    match b.get(i) {
                        None => return None,
                        Some(b'\'') if b.get(i + 1) == Some(&b'\'') => {
                            plain = false;
                            i += 2;
                        }
                        Some(b'\'') => {
                            i += 1;
                            break;
                        }
                        Some(b'\\') => {
                            plain = false;
                            i += 1;
                        }
                        Some(_) => i += 1,
                    }
                }
                // A prefix letter (`E'…'`, `B'…'`) makes it another literal.
                let prefixed = start > 0 && ident(b[start - 1]);
                if in_list && !(plain && !prefixed) {
                    dirty_list = true;
                }
                if in_filter && plain && !prefixed {
                    grouped_literal |= depth != 0;
                    out.push_str(&text[copied..start]);
                    literals.push(text[start..i].to_string());
                    out.push('$');
                    out.push_str(&literals.len().to_string());
                    copied = i;
                }
            }
            c if c.is_ascii_digit() && (i == 0 || !(ident(b[i - 1]) || b[i - 1] == b'.')) => {
                let start = i;
                while i < b.len() && (b[i].is_ascii_digit() || b[i] == b'.') {
                    i += 1;
                }
                // `1e5`, `2x`: not a plain number, and part of something else.
                if i < b.len() && (ident(b[i]) || b[i] == b'.') {
                    while i < b.len() && ident(b[i]) {
                        i += 1;
                    }
                    if in_list {
                        dirty_list = true;
                    }
                    continue;
                }
                let literal = &text[start..i];
                // A signed number is rewritten by the text path (`k = -1`
                // becomes `k = - 1`), so it is no value a template can carry.
                let signed = text[..start].trim_end().ends_with(['-', '+']);
                if in_list && (signed || crate::core::rql::prepared::literal_class(literal) != Some(0)) {
                    dirty_list = true;
                }
                if in_filter && !signed && crate::core::rql::prepared::literal_class(literal) == Some(0) {
                    grouped_literal |= depth != 0;
                    out.push_str(&text[copied..start]);
                    literals.push(literal.to_string());
                    out.push('$');
                    out.push_str(&literals.len().to_string());
                    copied = i;
                }
            }
            c if ident(c) => {
                let start = i;
                while i < b.len() && ident(b[i]) {
                    i += 1;
                }
                {
                    let word = &text[start..i];
                    if in_list {
                        dirty_list = true;
                    }
                    let after_not = word_was_not;
                    word_was_not = word.eq_ignore_ascii_case("NOT");
                    before = if ["WHERE", "AND", "OR", "NOT"].iter().any(|k| word.eq_ignore_ascii_case(k)) {
                        BeforeParen::Connective
                    } else if word.eq_ignore_ascii_case("IN") && !after_not {
                        BeforeParen::List
                    } else {
                        BeforeParen::Other
                    };
                    if depth != 0 && ["SELECT", "WITH", "VALUES", "TABLE"].iter().any(|k| word.eq_ignore_ascii_case(k)) {
                        nested_select = true;
                    }
                }
                if depth == 0 {
                    let word = &text[start..i];
                    // Clause keywords are 3 to 9 letters; anything else is a
                    // name and is not compared with them.
                    let candidates: &[&str] = match (word.len(), word.as_bytes()[0].to_ascii_uppercase()) {
                        (3..=9, b'W') => &["WHERE", "WINDOW"],
                        (3..=9, b'G') => &["GROUP"],
                        (3..=9, b'O') => &["ORDER", "OFFSET"],
                        (3..=9, b'L') => &["LIMIT"],
                        (3..=9, b'H') => &["HAVING"],
                        (3..=9, b'F') => &["FETCH", "FOR"],
                        (3..=9, b'U') => &["UNION"],
                        (3..=9, b'I') => &["INTERSECT"],
                        (3..=9, b'E') => &["EXCEPT"],
                        (3..=9, b'R') => &["RETURNING"],
                        _ => &[],
                    };
                    if let Some(k) = candidates.iter().find(|k| word.eq_ignore_ascii_case(k)) {
                        in_where = *k == "WHERE";
                    }
                }
            }
            _ => i += 1,
        }
    }
    if literals.is_empty() || (grouped_literal && nested_select) || dirty_list {
        return None;
    }
    out.push_str(&text[copied..]);
    Some((out, literals))
}

/// One simple-query statement: from a learned parse when its template has
/// one, watched while one is being learned, as text otherwise.
async fn execute_text_statement<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    stmt: &str,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let template = match text_shapes_on().load(std::sync::atomic::Ordering::Relaxed) {
        true => text_template(stmt),
        false => None,
    };
    match template {
        Some((template, literals)) => {
            Box::pin(execute_watched(database, state, stream, Watched::Text(template.into()), stmt, Some(literals), &[], false)).await
        }
        None => execute_recorded(database, state, stream, stmt, &[], false, None).await,
    }
}

/// Whether a value's literal is a number with a fraction (`5.5`, `1.`): a
/// quoted string holding a point is not one.
fn is_fraction(literal: &str) -> bool {
    !literal.starts_with('\'') && literal.contains('.')
}

/// What a watched statement does this time.
enum WatchStep {
    /// Run from the learned parse, with this execution's values.
    Run(PreparedRun),
    /// Run as text, and learn from what the text path does.
    Watch,
    /// Run as text.
    Text,
}

/// The express plan of the statement `key` names and this execution's
/// values, for a run [`watch_step`] just chose: what [`execute_prepared`]
/// asks before the executor. `None` in a transaction block (the lane reads
/// as a statement of its own), with the lane off, or where
/// [`express_plan`] gives none.
///
/// Every gate a session puts before a learned run (privileges, row-level
/// security, a temporary table, an encrypted column) was passed to get
/// here, and the lane answers what the executor would for the same parse.
fn express_for(
    state: &mut SessionState,
    database: &Arc<Database>,
    key: &Watched<'_>,
    generation: u64,
    literals: Option<Vec<String>>,
) -> Option<(StdArc<crate::core::rql::express::ExpressPlan>, Vec<String>)> {
    if state.transaction.is_some() || !crate::core::rql::express::enabled() || !pgwire_express_on() {
        return None;
    }
    let literals = literals?;
    let (prepared, _) = watched_slot(state, database, key, false)?;
    let plan = {
        let written: smallvec::SmallVec<[&str; 4]> = literals.iter().map(String::as_str).collect();
        let (learned, _) = express_plan(prepared, database, generation, &written)?;
        learned.express.get()?.clone()?
    };
    Some((plan, literals))
}

/// The lane's answer to a learned run, taken before the statement is set
/// up to run ([`execute_recorded`]): `None` when the lane has no plan for
/// it or declines, and the statement then runs as every statement does.
///
/// What a statement is given and this has not: a cancel signal, a deadline
/// and a lock owner (the lane waits for nothing and ends in microseconds),
/// a statement clock (it calls no function), a notice collector (it raises
/// none). What it keeps: the two guards on the statement's text, the
/// statement's failure flags reset, the idle trimmer's count, and its
/// record in the statement log under the learned statement's shape.
fn express_ahead(database: &Arc<Database>, state: &mut SessionState, query: &str, run: &mut PreparedRun) -> Option<Vec<u8>> {
    let (plan, literals) = run.express.as_ref()?;
    // A policy that reads statements sees them on the statement's path;
    // a statement a guard refuses is refused there, with its message.
    if crate::core::policy_hooks::installed()
        || state.partition_internal
        || catalogue_guard(state, query).is_some()
        || crate::core::column_crypto::guard(database, query).is_err()
    {
        return None;
    }
    #[cfg(feature = "query_stats")]
    let clock = crate::core::query_stats::express_begin();
    let answer = {
        let written: smallvec::SmallVec<[&str; 4]> = literals.iter().map(String::as_str).collect();
        plan.run(database, &written)
    };
    let Some(answer) = answer else {
        // Declined once for these values: the executor is not asked to
        // ask the lane again.
        run.express = None;
        return None;
    };
    state.statement_failed = false;
    state.statement_error = None;
    state.statement_sqlstate = None;
    state.error_text.clear();
    state.error_text.push_str(query);
    crate::idle_trim::express_statement();
    PGWIRE_EXPRESS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    #[cfg(feature = "query_stats")]
    if let Some(clock) = clock {
        let rows = crate::core::row::row::count_serialized_rows(&answer[1..]);
        crate::core::query_stats::express_finish(clock, &run.stats, rows, query, &state.database_name, &state.principal.name);
    }
    Some(answer)
}

/// Whether a PostgreSQL-protocol session's learned point reads take the
/// express lane (and with it a MySQL or SQL Server session's, which run on
/// one). On unless `RDB_EXPRESS_PGWIRE=0`.
fn pgwire_express_on() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| !matches!(std::env::var("RDB_EXPRESS_PGWIRE").as_deref(), Ok("0" | "false" | "off")))
}

/// Learned point reads a PostgreSQL-protocol session had the lane answer.
pub static PGWIRE_EXPRESS: crate::core::striped::Striped = crate::core::striped::Striped::new();

/// The express plan (`core::rql::express`) of a statement whose learned
/// state is `prepared`, for an execution bringing `literals`, and the
/// learned statement it belongs to: `Some` only where [`watch_step`] would
/// answer [`WatchStep::Run`] for the same execution, and only for a
/// statement with nothing listed, whose every value is then a value of the
/// template and nothing else.
///
/// `prepared` is not changed: an execution this turns away (a schema
/// change since the parse was learned included) is `watch_step`'s, which
/// decides what the statement does next.
fn express_plan<'p>(
    prepared: &'p PreparedSelect,
    database: &Arc<Database>,
    generation: u64,
    literals: &[&str],
) -> Option<(&'p PreparedLearned, &'p crate::core::rql::express::ExpressPlan)> {
    use crate::core::rql::express::Why;
    use crate::core::rql::prepared as pr;
    let l = match prepared {
        PreparedSelect::Ready(l) => l,
        // Learned once and asked the same values again: the parse answers
        // exactly those (`watch_step`), with the index checked for them.
        PreparedSelect::Candidate(l)
            if l.exact && literals.len() == l.literals.len() && literals.iter().zip(&l.literals).all(|(now, first)| *now == first.as_str()) =>
        {
            l
        }
        _ => return Why::NotReady.left(),
    };
    if l.generation != generation {
        return Why::Stale.left();
    }
    // As `watch_step` runs them: a pinned or tied value only as the literal
    // it was learned with (learned from one key asked twice, a statement
    // answers that key until another comes and is watched).
    let moved = |flags: &[bool]| {
        flags.iter().zip(literals.iter().zip(&l.literals)).any(|(flag, (now, first))| *flag && *now != first.as_str())
    };
    if literals.len() != l.classes.len() || moved(&l.pinned) || moved(&l.tied) || l.listed.iter().any(|i| *i) {
        return Why::Values.left();
    }
    // As `watch_step` classes them: a value the text never names arrives
    // empty and has no class.
    if literals.iter().zip(&l.classes).any(|(lit, class)| lit.is_empty() || pr::literal_class(lit) != Some(*class)) {
        return Why::Values.left();
    }
    let LearnedIndex::Ready(index) = &l.index else {
        return Why::NoIndex.left();
    };
    let plan = l
        .express
        .get_or_init(|| {
            crate::core::rql::express::ExpressPlan::derive(database, &l.table_name, &l.query_row, index, l.shape_epoch)
                .map(|mut plan| {
                    plan.text_typed = declares_text_typed(database, &l.table_name);
                    StdArc::new(plan)
                })
        })
        .as_deref();
    match plan {
        Some(plan) => Some((l, plan)),
        None => Why::NoPlan.left(),
    }
}

/// Decides [`WatchStep`] for a statement whose learned state is `prepared`
/// and whose text, values as `$n`, is `sql`; `literals` are this
/// execution's values as written and `classes` their literal classes.
fn watch_step(
    prepared: &mut PreparedSelect,
    sql: &str,
    generation: u64,
    literals: &Option<Vec<String>>,
    classes: &Option<Vec<u8>>,
) -> WatchStep {
    use crate::core::rql::prepared as pr;
    if let PreparedSelect::Ready(l) | PreparedSelect::Candidate(l) = &*prepared {
        if l.generation != generation {
            *prepared = PreparedSelect::Unknown;
        }
    }
    match &*prepared {
        PreparedSelect::Ineligible => WatchStep::Text,
        PreparedSelect::Ready(l) | PreparedSelect::Candidate(l)
            if literals.as_ref().is_some_and(|lits| {
                l.listed.iter().zip(lits).any(|(listed, lit)| *listed && is_fraction(lit))
            }) =>
        {
            // A fraction as an item of a learned list: the text path
            // compares that list at another type.
            WatchStep::Text
        }
        PreparedSelect::Ready(l)
            if literals.as_ref().is_some_and(|lits| {
                l.tied.iter().zip(lits.iter().zip(&l.literals)).any(|(tied, (now, first))| *tied && now != first)
            }) =>
        {
            // A tied value with another literal: its place is not known.
            WatchStep::Text
        }
        PreparedSelect::Ready(l) => match (literals, classes) {
            // A pinned value that comes as another literal: watched, to
            // learn whether the template places it (`learn_into`).
            (Some(lits), Some(cls))
                if *cls == l.classes
                    && l.pinned.iter().zip(lits.iter().zip(&l.literals)).any(|(pin, (now, first))| *pin && now != first) =>
            {
                WatchStep::Watch
            }
            (Some(lits), Some(cls)) if *cls == l.classes => {
                let mut query_row = l.query_row.clone();
                query_row.where_clause = l.template.render(lits);
                let point = match &l.index {
                    // A partitioned table's derivation is the express lane's:
                    // the executor routes by `key` and reads the partition.
                    LearnedIndex::Ready(plan) if l.route.is_none() => {
                        plan.bind(lits, query_row.where_clause.as_str().into())
                    }
                    _ => None,
                };
                WatchStep::Run(PreparedRun {
                    rows: Box::new(pr::PreparedRows {
                        table_name: l.table_name.clone(),
                        query_row,
                        // This execution's own values, through the cached
                        // derivation (I11).
                        key: l.route.as_ref().and_then(|plan| plan.bind(lits)),
                        point,
                        shape_epoch: l.shape_epoch,
                    }),
                    fields: l.fields.clone(),
                    scales: l.scales.clone(),
                    express: None,
                    #[cfg(feature = "query_stats")]
                    stats: l.stats.clone(),
                })
            }
            _ => WatchStep::Text,
        },
        PreparedSelect::Candidate(l) => match (literals, classes) {
            (Some(lits), Some(cls)) if l.exact && *lits == l.literals && *cls == l.classes => {
                let mut query_row = l.query_row.clone();
                query_row.where_clause = l.template.render(lits);
                // Checked for exactly these literals (`settle_index`).
                let point = match &l.index {
                    // A partitioned table's derivation is the express lane's:
                    // the executor routes by `key` and reads the partition.
                    LearnedIndex::Ready(plan) if l.route.is_none() => {
                        plan.bind(lits, query_row.where_clause.as_str().into())
                    }
                    _ => None,
                };
                WatchStep::Run(PreparedRun {
                    rows: Box::new(pr::PreparedRows {
                        table_name: l.table_name.clone(),
                        query_row,
                        key: None,
                        point,
                        shape_epoch: l.shape_epoch,
                    }),
                    fields: l.fields.clone(),
                    scales: l.scales.clone(),
                    express: None,
                    #[cfg(feature = "query_stats")]
                    stats: l.stats.clone(),
                })
            }
            (_, Some(_)) => WatchStep::Watch,
            _ => WatchStep::Text,
        },
        PreparedSelect::Retry(_) => {
            if classes.is_some() { WatchStep::Watch } else { WatchStep::Text }
        }
        PreparedSelect::Unknown => {
            let shaped = value_free_shape(sql) == Some(ValueFreeShape::SameShape)
                && pr::compared_columns(sql).is_some_and(|c| Some(c.len()) == literals.as_ref().map(Vec::len));
            if !shaped {
                *prepared = PreparedSelect::Ineligible;
                WatchStep::Text
            } else if classes.is_some() {
                WatchStep::Watch
            } else {
                WatchStep::Text
            }
        }
    }
}

async fn execute_watched<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    key: Watched<'_>,
    query: &str,
    literals: Option<Vec<String>>,
    result_formats: &[i16],
    omit_description: bool,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    use crate::core::rql::prepared as pr;

    let generation = database
        .schema_generation
        .load(std::sync::atomic::Ordering::Acquire);
    // Each value's literal as it stands in `query`, and its class.
    let classes: Option<Vec<u8>> = literals
        .as_ref()
        .and_then(|l| l.iter().map(|x| pr::literal_class(x)).collect());

    // A temporary table hides the table of its name for this session
    // (`temp_tables`), and only the text path's rewrite knows it: a parse
    // learned before the temporary table was made names the real one. Such a
    // statement runs as text, and nothing is learned or forgotten for it.
    let names_a_temporary = !state.temp_tables.is_empty() && temp_tables::rewrite(&state.temp_tables, query).is_some();
    // Nor a statement naming a catalogue: the text path guards and masks
    // it, and a learned parse would do neither.
    let names_a_catalogue = crate::core::rql::privileges::may_name_catalog(query);
    // Nor one naming a table with an encrypted column: only the text path
    // is guarded against computing on its ciphertext.
    let names_encrypted = crate::core::column_crypto::touches(database, query);
    let step = match watched_slot(state, database, &key, true) {
        _ if names_a_temporary || names_a_catalogue || names_encrypted => WatchStep::Text,
        None => WatchStep::Text,
        Some((prepared, sql)) => watch_step(prepared, &sql, generation, &literals, &classes),
    };
    // A non-superuser's privileges are checked on the text path
    // (`privilege_statements::check`), which a learned parse skips, and a
    // REVOKE changes no schema: without this a role kept reading through a
    // parse learned before it lost the privilege. A refusal runs the text,
    // which answers it.
    let step = match step {
        WatchStep::Run(_) if privilege_statements::check(database, state, query).await.is_some() => WatchStep::Text,
        // Row-level security (R3) puts its predicates in on the text path
        // too: a parse learned without them would read every row.
        WatchStep::Run(_)
            if !state.principal.may_administer()
                && !matches!(
                    crate::core::rql::policies::context(
                        database,
                        query,
                        &crate::core::rql::policies::Actor { role: &state.principal.name, superuser: false },
                        state.current_tx(),
                    )
                    .await,
                    Ok(None)
                ) =>
        {
            WatchStep::Text
        }
        other => other,
    };

    // A prepared keyed write (`learned_write`): the text path makes a
    // statement of it for the executor, the same but for the values on
    // every execution. Asked here what the text path asks that no schema
    // change announces: the role's privileges, row-level security, the
    // table's triggers, a read-only transaction.
    if matches!(step, WatchStep::Text)
        && !(names_a_temporary || names_a_catalogue || names_encrypted)
        && learned_write::enabled()
        && !state.view_internal
        && let Watched::Named(name) = &key
        && let Some(values) = literals.as_ref()
    {
        enum Write {
            Run(learned_write::Kind, String),
            Watch,
            Text,
        }
        let write = match state.statements.get_mut(*name) {
            Some(info) => {
                let sql = info.sql.clone();
                match info.write.step(&sql, generation, values) {
                    learned_write::Step::Run(template) => Write::Run(template.kind(), template.render(values)),
                    learned_write::Step::Watch => Write::Watch,
                    learned_write::Step::Text => Write::Text,
                }
            }
            None => Write::Text,
        };
        let read_only = state.transaction.as_ref().map(|t| t.read_only).unwrap_or(state.default_read_only);
        let plain = !matches!(write, Write::Text)
            && !read_only
            && !crate::core::write_floor::is_low()
            && state.transaction.as_ref().is_none_or(|t| database.block_drops_pending(t.id).is_empty())
            && privilege_statements::check(database, state, query).await.is_none()
            && (state.principal.may_administer()
                || matches!(
                    crate::core::rql::policies::context(
                        database,
                        query,
                        &crate::core::rql::policies::Actor { role: &state.principal.name, superuser: false },
                        state.current_tx(),
                    )
                    .await,
                    Ok(None)
                ))
            && trigger_exec::triggered_write(database, state, query).await.is_none();
        match write {
            Write::Run(kind, text) if plain => {
                state.learned_write = Some((query.to_string(), kind, text));
                let result =
                    execute_recorded(database, state, stream, query, result_formats, omit_description, None).await;
                // Not reached (a guard above the statement path answered):
                // it must not be there for the next statement.
                state.learned_write = None;
                return result;
            }
            Write::Watch if plain => {
                state.write_capture = Some(learned_write::Capture::watching(query));
                let result =
                    execute_recorded(database, state, stream, query, result_formats, omit_description, None).await;
                let capture = match state.write_capture.take() {
                    Some(learned_write::Capture::Took(kind, text)) if result.is_ok() && !state.statement_failed => {
                        Some((kind, text))
                    }
                    _ => None,
                };
                if let Some(info) = state.statements.get_mut(*name) {
                    info.write.taught(generation, values, capture);
                }
                return result;
            }
            _ => {}
        }
    }

    match step {
        WatchStep::Run(mut run) => {
            run.express = express_for(state, database, &key, generation, literals);
            // Answered by the lane: the rows go out as the executor's
            // would, with none of what a statement is given to run in.
            if let Some(answer) = express_ahead(database, state, query, &mut run) {
                match key {
                    Watched::Named(_) => PREPARED_RUNS.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
                    Watched::Text(_) => {
                        TEXT_RUNS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        0
                    }
                };
                return send_engine_response(
                    state,
                    stream,
                    query,
                    answer,
                    PurposeKind::QueryRows,
                    run.fields.as_deref().map(std::borrow::Cow::Borrowed),
                    run.scales.as_deref(),
                    result_formats,
                    omit_description,
                )
                .await;
            }
            state.stale_plan = false;
            let result =
                execute_recorded(database, state, stream, query, result_formats, omit_description, Some(run)).await;
            if std::mem::take(&mut state.stale_plan) {
                // The executor found the table reshaped after this parse was
                // learned, once it held the lock, and the text path answered
                // instead (§7 `shape_epoch`): the parse is learned again.
                if let Some((prepared, _)) = watched_slot(state, database, &key, false) {
                    *prepared = PreparedSelect::Unknown;
                }
            } else {
                match key {
                    Watched::Named(_) => PREPARED_RUNS.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
                    Watched::Text(_) => {
                        TEXT_RUNS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        0
                    }
                };
            }
            result
        }
        WatchStep::Text => execute_recorded(database, state, stream, query, result_formats, omit_description, None).await,
        WatchStep::Watch => {
            // Boxed: a statement is watched only while its parse is learned,
            // twice, and held inline this arm tripled the future of every
            // execution, which each layer above copies whole as it moves it.
            let (result, capture) = Box::pin(pr::capturing(execute_recorded(
                database,
                state,
                stream,
                query,
                result_formats,
                omit_description,
                None,
            )))
            .await;
            if result.is_ok() && !state.statement_failed {
                if let (Some(literals), Some(classes)) = (literals, classes) {
                    learn_prepared(database, state, &key, generation, literals, classes, capture);
                    let check = watched_slot(state, database, &key, false).and_then(|(p, _)| pending_index(p));
                    if let Some(check) = check {
                        let ok = Box::pin(check_index(database, &check)).await;
                        if let Some((prepared, _)) = watched_slot(state, database, &key, false) {
                            settle_index(database, prepared, &check, ok);
                        }
                    }
                }
            }
            result
        }
    }
}

/// Executions of a prepared `SELECT` that ran from a cached parse. For tests
/// and diagnostics: it is how a test tells the fast path ran at all.
pub static PREPARED_RUNS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Executions of a simple-query `SELECT` that ran from a parse learned for
/// its template ([`text_template`]). Counted apart from [`PREPARED_RUNS`], so
/// a test of either reads only its own.
pub static TEXT_RUNS: crate::core::striped::Striped = crate::core::striped::Striped::new();

/// Whether simple-query `SELECT`s learn and use a parse for their template.
/// On unless `RDB_TEXT_SHAPES=0` at start (for A/B) or a test turns it off,
/// as the tests whose oracle is the plain text path do.
static TEXT_SHAPES_ON: std::sync::OnceLock<std::sync::atomic::AtomicBool> = std::sync::OnceLock::new();

fn text_shapes_on() -> &'static std::sync::atomic::AtomicBool {
    TEXT_SHAPES_ON.get_or_init(|| {
        std::sync::atomic::AtomicBool::new(std::env::var("RDB_TEXT_SHAPES").map_or(true, |v| v != "0"))
    })
}

/// Turns the simple-query template cache on or off for the whole process.
pub fn set_text_shapes(on: bool) {
    text_shapes_on().store(on, std::sync::atomic::Ordering::Relaxed);
}

/// What a watched execution teaches. The first yields a candidate; the next
/// with different values either confirms it, exactly, or rules the statement
/// out for good.
fn learn_prepared(
    database: &Arc<Database>,
    state: &mut SessionState,
    key: &Watched<'_>,
    generation: u64,
    literals: Vec<String>,
    classes: Vec<u8>,
    capture: crate::core::rql::prepared::Capture,
) {
    let Some((prepared, sql)) = watched_slot(state, database, key, false) else {
        return;
    };
    learn_into(database, prepared, &sql, generation, literals, classes, capture);
}

/// [`learn_prepared`] for a statement whose learned state is `prepared` and
/// whose text, values as `$n`, is `sql`.
fn learn_into(
    database: &Arc<Database>,
    prepared: &mut PreparedSelect,
    sql: &str,
    generation: u64,
    literals: Vec<String>,
    classes: Vec<u8>,
    capture: crate::core::rql::prepared::Capture,
) {
    use crate::core::rql::prepared as pr;
    // A schema change while it ran: what it saw may describe neither shape.
    if database.schema_generation.load(std::sync::atomic::Ordering::Acquire) != generation {
        return;
    }
    let Some(pr::Learned {
        table: table_name,
        query_row,
        fields,
        scales,
        shape_epoch,
    }) = capture.plain_only()
    else {
        *prepared = PreparedSelect::Ineligible;
        return;
    };
    // Every value is compared with a column whose literals no rewrite
    // reinterprets, and has that column's class.
    let Some(columns) = pr::compared_columns(sql) else {
        *prepared = PreparedSelect::Ineligible;
        return;
    };
    let Some(table) = database.schema_view(&table_name) else {
        return;
    };
    let mut wanted = Vec::with_capacity(columns.len());
    for c in &columns {
        let class = table
            .schema()
            .fields
            .iter()
            .find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(c))
            .and_then(|f| pr::class_for(&f.db_type));
        match class {
            Some(k) => wanted.push(k),
            None => {
                *prepared = PreparedSelect::Ineligible;
                return;
            }
        }
    }
    if classes != wanted {
        // These values cannot teach (a number for a text column, say); the
        // next ones may.
        return;
    }
    // A list is learned only over a column whose items are compared as they
    // are written: an integer column's whole numbers, a text column's
    // strings. A float or NUMERIC column's list is compared at a type the
    // items decide together.
    let listed = pr::listed_params(sql);
    for (i, c) in columns.iter().enumerate() {
        if !listed.get(i).copied().unwrap_or(false) {
            continue;
        }
        let ty = table.schema().fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(c)).map(|f| f.db_type.clone());
        let whole = matches!(
            ty,
            Some(DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32 | DbType::U64)
        );
        if !(whole || ty == Some(DbType::STRING)) {
            *prepared = PreparedSelect::Ineligible;
            return;
        }
        if literals.get(i).is_some_and(|l| is_fraction(l)) {
            return;
        }
    }
    let shape = pr::shape_of(&query_row);
    *prepared = match std::mem::take(prepared) {
        state @ (PreparedSelect::Unknown | PreparedSelect::Retry(_)) => match pr::WhereTemplate::derive_tied(&query_row.where_clause, &literals) {
            Some((template, tied)) => PreparedSelect::Candidate(Box::new(PreparedLearned {
                tries: match state {
                    PreparedSelect::Retry(n) => n,
                    _ => 0,
                },
                generation,
                table_name,
                query_row,
                shape,
                template,
                literals,
                classes,
                fields: fields.map(Into::into),
                scales: scales.map(Into::into),
                pinned: Vec::new(),
                tied: if tied.iter().any(|t| *t) { tied } else { Vec::new() },
                listed: pr::listed_params(sql),
                exact: false,
                route: None,
                index: LearnedIndex::None,
                express: Default::default(),
                shape_epoch,
                #[cfg(feature = "query_stats")]
                stats: Default::default(),
            })),
            // A value that also occurs elsewhere in the clause; another
            // execution may place it unambiguously, a few more may not.
            None => match state {
                PreparedSelect::Retry(n) if n >= DERIVE_TRIES => PreparedSelect::Ineligible,
                PreparedSelect::Retry(n) => PreparedSelect::Retry(n + 1),
                _ => PreparedSelect::Retry(1),
            },
        },
        PreparedSelect::Candidate(mut l) if literals == l.literals => {
            // The same statement again: it must make the same parse, and then
            // that parse answers these literals (`exact`). Anything else from
            // identical text is not a parse to keep.
            if l.table_name == table_name
                && l.shape_epoch == shape_epoch
                && l.shape == shape
                && l.fields.as_deref() == fields.as_deref()
                && l.scales.as_deref() == scales.as_deref()
                && l.classes == classes
                && l.template.render(&literals) == query_row.where_clause
            {
                l.exact = true;
                // Exact runs answer only these literals, so a key derived
                // now is checked, and used, for these literals only. A run
                // with other values later verifies the template, and its
                // plan is derived and checked again for both.
                if matches!(l.index, LearnedIndex::None) && l.route.is_none() {
                    l.index = derive_index(database, &l, &columns, &literals);
                    l.express = Default::default();
                }
                PreparedSelect::Candidate(l)
            } else {
                PreparedSelect::Ineligible
            }
        }
        // The values tied in the first execution came apart in this one:
        // which stood where was never known. Watched again from the start.
        PreparedSelect::Candidate(l)
            if l.tied.iter().zip(literals.iter().zip(&l.literals)).any(|(tied, (now, first))| *tied && now != first) =>
        {
            if l.tries >= DERIVE_TRIES { PreparedSelect::Ineligible } else { PreparedSelect::Retry(l.tries + 1) }
        }
        PreparedSelect::Candidate(mut l) => {
            if l.table_name == table_name
                && l.shape_epoch == shape_epoch
                && l.shape == shape
                && l.fields.as_deref() == fields.as_deref()
                && l.scales.as_deref() == scales.as_deref()
                && l.classes == classes
                && l.template.render(&literals) == query_row.where_clause
            {
                // A value the same as last time shows nothing about where
                // another would go, so it is pinned: the parse answers only
                // that literal there, which is the text both executions
                // made. (Such a statement used to be watched nine times and
                // then run as text for good, and a filter with any constant
                // in it, `id = 7 AND status <> 'gone'`, is one: its
                // template reads the constant as a value.)
                let same: Vec<bool> = literals.iter().zip(&l.literals).map(|(a, b)| a == b).collect();
                l.pinned = if same.iter().any(|s| *s) { same } else { Vec::new() };
                l.route = learn_route(database, &l, &columns, &literals);
                // On a partitioned table only where its key routes, and then
                // only for the express lane (`point` below stays unset).
                l.index = derive_index(database, &l, &columns, &literals);
                let mut query_row = query_row;
                query_row.where_clause = String::new();
                l.query_row = query_row;
                l.express = Default::default();
                PreparedSelect::Ready(l)
            } else {
                // The text path made something the template would not have:
                // a value rewritten by what it holds. Text path for good.
                PreparedSelect::Ineligible
            }
        }
        // Watched again because a pinned value came as another literal
        // (`watch_step`): the template placed it right, so it is a value
        // like the rest from here on; or it did not, and the text answers.
        PreparedSelect::Ready(mut l) => {
            if l.table_name == table_name
                && l.shape_epoch == shape_epoch
                && l.shape == shape
                && l.fields.as_deref() == fields.as_deref()
                && l.scales.as_deref() == scales.as_deref()
                && l.classes == classes
                && l.template.render(&literals) == query_row.where_clause
            {
                for (i, (pin, (now, first))) in l.pinned.iter_mut().zip(literals.iter().zip(&l.literals)).enumerate() {
                    if *pin && now != first && !l.tied.get(i).copied().unwrap_or(false) {
                        *pin = false;
                    }
                }
                PreparedSelect::Ready(l)
            } else {
                PreparedSelect::Ineligible
            }
        }
        other => other,
    };
}

/// The route derivation a statement just verified on a partitioned table
/// keeps (S16b): `Some` only for the full-key point shape, every key column
/// compared with exactly one parameter, and only when the key each of the
/// two verifying executions binds (`l.literals`, then `literals`) routes
/// exactly where `route_where` routes its rendered `WHERE`: one point, the
/// same one. That check is what admits only top-level equalities: an `OR`,
/// a range, a `NOT` or a second constant on the key routes elsewhere, and
/// the statement keeps routing its rendered `WHERE` per execution (S15).
fn learn_route(
    database: &Arc<Database>,
    l: &PreparedLearned,
    columns: &[String],
    literals: &[String],
) -> Option<crate::core::rql::prepared::RoutePlan> {
    use crate::core::partition::Route;
    let Some(crate::core::database::Relation::Partitioned(pt)) = database.relation(&l.table_name) else {
        return None;
    };
    let fields = &pt.shell().schema.fields;
    let key: Vec<(u32, DbType, &str)> = pt
        .spec()
        .ok()?
        .levels()
        .iter()
        .map(|level| {
            let field = fields.iter().find(|f| !f.is_deleted && f.write_order as u32 == level.write_order)?;
            Some((level.write_order, level.db_type.clone(), field.name.as_str()))
        })
        .collect::<Option<_>>()?;
    let plan = crate::core::rql::prepared::RoutePlan::derive(pt.uid(), &key, columns)?;
    for lits in [&l.literals[..], literals] {
        let bound = plan.bind(lits)?;
        let range = pt.keyed_range(bound.uid, &bound.levels)?;
        if pt.route_where(&l.template.render(lits)).ok()? != Route::Points(vec![range]) {
            return None;
        }
    }
    Some(plan)
}

/// A learned statement's index derivation (`prepared::IndexPlan`): none,
/// one derived when the statement became ready and not yet checked, or one
/// checked and in use.
#[derive(Debug, Clone, PartialEq, Eq)]
enum LearnedIndex {
    None,
    /// Derived, to be checked against the text path's candidates for the two
    /// verifying executions' values (`l.literals`, then `second`) before any
    /// run uses it ([`check_index`]).
    Pending { plan: crate::core::rql::prepared::IndexPlan, second: Vec<String> },
    Ready(crate::core::rql::prepared::IndexPlan),
}

/// The index derivation a statement that just became ready on a plain table
/// may use: every column of one of the table's unique indexes compared with
/// exactly one parameter. Only derived here; [`check_index`] decides.
fn derive_index(
    database: &Arc<Database>,
    l: &PreparedLearned,
    columns: &[String],
    literals: &[String],
) -> LearnedIndex {
    let table = match database.relation(&l.table_name) {
        Some(crate::core::database::Relation::Plain(table)) => table,
        // A partitioned table whose key this statement routes (`l.route`):
        // a unique index every partition has, holding the partition key, so
        // one key is one partition's. Read from a partition open now; the
        // check (`check_index`) reads the one each verifying key routes to.
        Some(crate::core::database::Relation::Partitioned(pt)) if l.route.is_some() => {
            let Some((_, part)) = pt.open_partitions_now().into_iter().next() else {
                return LearnedIndex::None;
            };
            let Ok(spec) = pt.spec() else {
                return LearnedIndex::None;
            };
            let name: StdArc<str> = pt.shell().schema.name.as_str().into();
            let holds_the_partition_key = |key: &Vec<(u32, DbType, StdArc<str>)>| {
                spec.levels().iter().all(|level| key.iter().any(|(wo, ty, _)| *wo == level.write_order && *ty == level.db_type))
            };
            return part
                .point_indexes()
                .unwrap_or_default()
                .iter()
                .filter(|key| holds_the_partition_key(key))
                .find_map(|key| crate::core::rql::prepared::IndexPlan::derive(name.clone(), key, columns))
                .map_or(LearnedIndex::None, |mut plan| {
                    let pins: Vec<(usize, &str)> =
                        plan.slots.iter().zip(&plan.names).map(|(slot, name)| (slot.param, &**name)).collect();
                    plan.exact = l.template.pins_exactly(&pins);
                    LearnedIndex::Pending { plan, second: literals.to_vec() }
                });
        }
        _ => return LearnedIndex::None,
    };
    let name: StdArc<str> = table.schema.name.as_str().into();
    // A table that cannot answer (a shell) has no index to derive from.
    table
        .point_indexes()
        .unwrap_or_default()
        .iter()
        .find_map(|key| crate::core::rql::prepared::IndexPlan::derive(name.clone(), key, columns))
        .map_or(LearnedIndex::None, |mut plan| {
            let pins: Vec<(usize, &str)> = plan.slots.iter().zip(&plan.names).map(|(slot, name)| (slot.param, &**name)).collect();
            plan.exact = l.template.pins_exactly(&pins);
            LearnedIndex::Pending { plan, second: literals.to_vec() }
        })
}

/// What [`check_index`] needs from a statement whose index derivation is
/// pending, copied out so no lock is held while it reads the table.
pub(crate) struct IndexCheck {
    generation: u64,
    shape_epoch: u64,
    table_name: String,
    template: crate::core::rql::prepared::WhereTemplate,
    plan: crate::core::rql::prepared::IndexPlan,
    values: [Vec<String>; 2],
}

/// `prepared`'s pending index derivation, if it has one.
fn pending_index(prepared: &PreparedSelect) -> Option<IndexCheck> {
    let l = match prepared {
        PreparedSelect::Ready(l) => l,
        PreparedSelect::Candidate(l) if l.exact => l,
        _ => return None,
    };
    let LearnedIndex::Pending { plan, second } = &l.index else {
        return None;
    };
    Some(IndexCheck {
        generation: l.generation,
        shape_epoch: l.shape_epoch,
        table_name: l.table_name.clone(),
        template: l.template.clone(),
        plan: plan.clone(),
        values: [l.literals.clone(), second.clone()],
    })
}

/// Whether `check`'s derivation may stand in for the rendered `WHERE`'s own
/// candidates: for each verifying execution's values, the clause pins every
/// key column by a top-level equality with the bound value, and the key
/// finds exactly the candidate rows the text path finds. The first is what
/// makes the key a superset of the matches on any data; the second is kept
/// as a check of the binding. Both lookups must answer: a table with no
/// candidates by index either way (an index not ready, loading) keeps
/// nothing.
async fn check_index(database: &Arc<Database>, check: &IndexCheck) -> bool {
    let relation = database.relation(&check.table_name);
    if database.slot_shape_epoch(&check.table_name) != Some(check.shape_epoch) {
        return false;
    }
    for values in &check.values {
        let where_clause = check.template.render(values);
        let Some(key) = check.plan.bind(values, where_clause.as_str().into()) else {
            return false;
        };
        let levels: Vec<(u32, DbType, &[u8])> = key.levels.iter().map(|(w, t, b)| (*w, t.clone(), &b[..])).collect();
        // The table the key's rows are in: a plain table's own, or the one
        // partition a partitioned table's key routes to, materialized and
        // opened. Both verifying keys must reach one.
        let table = match &relation {
            Some(crate::core::database::Relation::Plain(table)) => table.clone(),
            Some(crate::core::database::Relation::Partitioned(pt)) => {
                let Ok(spec) = pt.spec() else {
                    return false;
                };
                let Some(routed) = spec
                    .levels()
                    .iter()
                    .map(|level| levels.iter().find(|(wo, ty, _)| *wo == level.write_order && *ty == level.db_type).cloned())
                    .collect::<Option<Vec<_>>>()
                else {
                    return false;
                };
                let Some(range) = pt.keyed_range(pt.uid(), &routed) else {
                    return false;
                };
                let Ok(epoch) = pt.epoch() else {
                    return false;
                };
                let Ok(planned) = pt.materialized_in(&epoch, range) else {
                    return false;
                };
                let [(pid, open)] = planned.as_slice() else {
                    return false;
                };
                match open {
                    Some(table) => table.clone(),
                    None => match pt.open_part(*pid).await {
                        Ok(table) => table,
                        Err(_) => return false,
                    },
                }
            }
            _ => return false,
        };
        let names: Vec<&str> = key.names.iter().map(|n| &**n).collect();
        // The clause itself must pin the key, column by column, by equality
        // (`Table::pins_key_by_equality`). The comparison of candidates
        // below cannot say so: `id > 0` and `id = 0` name the same candidate
        // rows, none, on a table holding no row past 0, and the same one row
        // for `id >= $1` asked at the highest key.
        if !table.pins_key_by_equality(&where_clause, &levels) {
            return false;
        }
        // Both outside any key scope: the text candidates are the ones the
        // rendered `WHERE` alone gives. Rows appended between the two reads
        // count on one side only, which costs the plan and nothing else.
        let (Ok(Some(by_key)), Ok(Some(by_text))) =
            (table.candidates_for_key(&levels, &names).await, table.build_candidates(&where_clause, None).await)
        else {
            return false;
        };
        if (by_key.slots(), by_key.n_slots()) != (by_text.slots(), by_text.n_slots()) {
            return false;
        }
    }
    true
}

/// Records [`check_index`]'s answer, `ok`, for the derivation `check` was
/// taken from, if `prepared` still holds it: unchanged schema, same table
/// instance, same derivation still pending. A failed check keeps the
/// statement ready without an index derivation, for good.
fn settle_index(database: &Arc<Database>, prepared: &mut PreparedSelect, check: &IndexCheck, ok: bool) {
    let l = match prepared {
        PreparedSelect::Ready(l) => l,
        PreparedSelect::Candidate(l) if l.exact => l,
        _ => return,
    };
    if l.generation != check.generation
        || l.shape_epoch != check.shape_epoch
        || database.schema_generation.load(std::sync::atomic::Ordering::Acquire) != check.generation
        || !matches!(&l.index, LearnedIndex::Pending { plan, .. } if *plan == check.plan)
    {
        return;
    }
    l.index = if ok { LearnedIndex::Ready(check.plan.clone()) } else { LearnedIndex::None };
    l.express = Default::default();
}

/// One statement, with what its text says it reads and writes when it runs
/// in a serializable block (`mvcc::ssi`'s hint). Transaction control and a
/// statement of a failed block get none: a refusal there would fail the
/// rollback's own table accesses.
async fn run_statement<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    stmt: &str,
    result_formats: &[i16],
    omit_description: bool,
    prepared: Option<PreparedRun>,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    if state.transaction.as_ref().is_some_and(|t| t.level == IsolationLevel::Serializable && !t.failed)
        && ssi_hint::recorded_statement(stmt)
    {
        let hint = ssi_hint::of(database, stmt);
        return Box::pin(crate::core::mvcc::ssi::scope(
            hint,
            run_statement_plain(database, state, stream, stmt, result_formats, omit_description, prepared),
        ))
        .await;
    }
    run_statement_plain(database, state, stream, stmt, result_formats, omit_description, prepared).await
}

/// One statement: its cached parse when it has one, its text otherwise.
async fn run_statement_plain<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    stmt: &str,
    result_formats: &[i16],
    omit_description: bool,
    prepared: Option<PreparedRun>,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    match prepared {
        // A learned parse reads under the statement's one snapshot, as the
        // text path below reads a read-only statement: a partitioned table's
        // fan-out takes its `Visibility` from the scope, so no later read of
        // the same statement can take another (I7 on the fast path).
        //
        // Not every learned parse is read-only. A plain table's `SELECT …
        // FOR UPDATE` is learned too (nothing in `compared_columns` refuses
        // it), and `is_read_only` keeps its text out of the scope, because a
        // conflict retry under the first attempt's snapshot would meet the
        // same superseded versions and conflict again. A learned parse is a
        // plain single-table `SELECT` (a CTE, subquery or union is a rewrite,
        // never learned), so a locking clause, which the parse records in
        // `row_lock`, is its only way to be more than a read.
        Some(run) if run.rows.query_row.row_lock.is_none() => {
            crate::core::rql::statement_snapshot::scope(execute_prepared(
                database,
                state,
                stream,
                stmt,
                run,
                result_formats,
                omit_description,
            ))
            .await
        }
        Some(run) => execute_prepared(database, state, stream, stmt, run, result_formats, omit_description).await,
        // A read-only statement's subqueries, CTEs and relations are read under
        // one snapshot, as PostgreSQL reads a statement; see `statement_snapshot`.
        None if crate::core::rql::statement_snapshot::is_read_only(stmt) => {
            crate::core::rql::statement_snapshot::scope(execute_single_statement(
                database,
                state,
                stream,
                stmt,
                result_formats,
                omit_description,
            ))
            .await
        }
        // An UPDATE or DELETE fed by a CTE or a derived table, which are
        // read here before the write runs: one snapshot for the whole of it.
        //
        // Outside a block it is replayed whole when it ends in a write
        // conflict: its CTEs and derived tables are read again, in a scope of
        // their own, as a plain write's retry reads afresh. Replaying only
        // the write left it under the bodies' snapshot, where every replay
        // met the same superseded version (100% 40001 against an incrementer
        // of the same row). Inside a block the statement cannot be undone
        // alone, and its conflict is reported.
        None if crate::core::rql::statement_snapshot::is_write_read_at_the_wire(stmt) => {
            let replays = if state.current_tx().is_none() { WIRE_REPLAYS } else { 1 };
            for attempt in 1..=replays {
                state.defer_conflict = attempt < replays;
                state.deferred_conflict = false;
                state.statement_failed = false;
                state.statement_error = None;
                state.statement_sqlstate = None;
                let ran = crate::core::rql::statement_snapshot::write_scope(execute_single_statement(
                    database,
                    state,
                    stream,
                    stmt,
                    result_formats,
                    omit_description,
                ))
                .await;
                state.defer_conflict = false;
                ran?;
                if !state.deferred_conflict {
                    break;
                }
                state.deferred_conflict = false;
                tokio::task::yield_now().await;
            }
            Ok(())
        }
        None => execute_single_statement(database, state, stream, stmt, result_formats, omit_description).await,
    }
}

/// How many times the wire runs a CTE- or derived-table-fed write that
/// ends in a write conflict (`run_statement`), its reads taken afresh each
/// time; the last attempt's conflict is reported.
const WIRE_REPLAYS: usize = 4;

/// Runs a prepared `SELECT` from its cached parse. What it skips is the
/// statement text's parsing; what it keeps is everything the text path does
/// around a plain `SELECT`: the aborted-block refusal, the transaction it runs
/// in, and the reply.
async fn execute_prepared<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    stmt: &str,
    run: PreparedRun,
    result_formats: &[i16],
    omit_description: bool,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // Here rather than where the run was chosen: this is inside the
    // statement's measured scope (`execute_recorded_inner`), and outside it
    // the note reaches nothing.
    #[cfg(feature = "query_stats")]
    crate::core::query_stats::note_shape(&run.stats);
    // A statement ran in the block (`SessionTransaction::queried`).
    if let Some(t) = state.transaction.as_mut() {
        t.queried = true;
    }
    if state.transaction.as_ref().is_some_and(|t| t.failed) {
        send_error_response(
            stream,
            "25P02",
            "current transaction is aborted, commands ignored until end of transaction block",
        )
        .await?;
        return Ok(());
    }
    let resp = match state.current_tx() {
        Some(tx) => {
            let purpose = QueryPurpose::PreparedRows(run.rows);
            crate::core::rql::executor::execute_in_txn(purpose, database.clone(), tx).await
        }
        // Inside an autocommit transaction even though it writes nothing: the
        // in-place overwrite gate sees readers only in `running`, so a read
        // on a bare snapshot could observe half of an in-place UPDATE, or an
        // overwrite whose transaction then aborted.
        None => {
            // The express lane first: the same rows from the same parse,
            // read on this thread with nothing waited for. It declines
            // whatever it is not certain of, and the executor answers.
            let lane = run.express.as_ref().and_then(|(plan, literals)| {
                let written: smallvec::SmallVec<[&str; 4]> = literals.iter().map(String::as_str).collect();
                plan.run(database, &written)
            });
            match lane {
                Some(answer) => {
                    PGWIRE_EXPRESS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    answer
                }
                None => {
                    let purpose = QueryPurpose::PreparedRows(run.rows);
                    crate::core::rql::executor::execute_with_sync(purpose, database.clone(), state.synchronous_commit())
                        .await
                }
            }
        }
    };
    // The table changed shape while this execution waited for its lock
    // (§7 `shape_epoch`, Q7; finding L7): the learned parse, description and
    // scales belong to another instance. Nothing was read; the statement's
    // text runs instead, under the same owner and in the same `Execute`.
    if resp.first() == Some(&3) && resp[1..] == *crate::core::rql::prepared::STALE_PLAN.as_bytes() {
        state.stale_plan = true;
        return Box::pin(execute_single_statement(database, state, stream, stmt, result_formats, omit_description))
            .await;
    }
    let result = send_engine_response(
        state,
        stream,
        stmt,
        resp,
        PurposeKind::QueryRows,
        run.fields.as_deref().map(std::borrow::Cow::Borrowed),
        run.scales.as_deref(),
        result_formats,
        omit_description,
    )
    .await;
    if state.statement_failed {
        match state.statement_error.as_deref() {
            Some(reason) => log::error!("Statement failed ({}): {}", reason, crate::core::redact::for_log(stmt)),
            None => log::error!("Statement failed: {}", crate::core::redact::for_log(stmt)),
        }
    }
    result
}

/// A prepared keyed write from its learned text (`learned_write`): what
/// the statement path does from the hand-off to the executor on, with the
/// text it would have arrived there with.
#[allow(clippy::too_many_arguments)]
async fn run_learned_write<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    stmt: &str,
    kind: learned_write::Kind,
    text: String,
    result_formats: &[i16],
    omit_description: bool,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // A statement ran in the block (`SessionTransaction::queried`).
    if let Some(t) = state.transaction.as_mut() {
        t.queried = true;
    }
    if state.transaction.as_ref().is_some_and(|t| t.failed) {
        send_error_response(
            stream,
            "25P02",
            "current transaction is aborted, commands ignored until end of transaction block",
        )
        .await?;
        return Ok(());
    }
    let (purpose, purpose_kind) = match kind {
        learned_write::Kind::Update => (QueryPurpose::UpdateRow(text), PurposeKind::UpdateRow),
        learned_write::Kind::Delete => (QueryPurpose::DeleteRow(text), PurposeKind::DeleteRow),
    };
    let resp = match state.current_tx() {
        Some(tx) => crate::core::rql::executor::execute_in_txn(purpose, database.clone(), tx).await,
        None => {
            crate::core::rql::executor::execute_with_sync(purpose, database.clone(), state.synchronous_commit()).await
        }
    };
    learned_write::RUNS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    send_engine_response(state, stream, stmt, resp, purpose_kind, None, None, result_formats, omit_description).await
}

async fn execute_recorded_inner<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    stmt: &str,
    result_formats: &[i16],
    omit_description: bool,
    prepared: Option<PreparedRun>,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // Whether this statement failed, and why, belongs to this statement. Reset
    // here rather than inside, where the reset sat below the early returns and
    // so left the previous statement's flag standing for them.
    state.statement_failed = false;
    state.statement_error = None;
    state.statement_sqlstate = None;

    #[cfg(not(feature = "query_stats"))]
    {
        return run_statement(
            database,
            state,
            stream,
            stmt,
            result_formats,
            omit_description,
            prepared,
        )
        .await;
    }

    #[cfg(feature = "query_stats")]
    {
        let Some(recording) = crate::core::query_stats::begin() else {
            return run_statement(
                database,
                state,
                stream,
                stmt,
                result_formats,
                omit_description,
                prepared,
            )
            .await;
        };

        // Boxed for the same reason the inner call is: this path is deep, and
        // the future of a statement is the largest one in the process.
        let running = Box::pin(run_statement(
            database,
            state,
            stream,
            stmt,
            result_formats,
            omit_description,
            prepared,
        ));
        let result = crate::core::query_stats::observe(recording.probe(), running).await;

        let failure = state
            .statement_failed
            // A failure always carries its message — `fail_statement` records
            // one — but the record should say a statement failed even if some
            // path one day reports one without.
            .then(|| {
                state
                    .statement_error
                    .clone()
                    .unwrap_or_else(|| "failed".to_string())
            });
        crate::core::query_stats::finish(
            recording,
            stmt,
            &state.database_name,
            &state.principal.name,
            failure.as_deref(),
        );
        result
    }
}

/// The rewrites every statement's text gets before anything parses it, in the
/// order they have to run, or the code and message it is refused with.
///
/// Shared by the pgwire listener (`execute_single_statement`) and the native
/// protocol (`database::run_native_query`). The native path used to have none
/// of them, so `CREATE UNIQUE INDEX`, `DATE '…'`, a comment holding
/// `IN (SELECT …)` and the rest were "Unrecognized query" there, or worse,
/// read differently. One chain keeps the two from drifting apart again.
pub(crate) fn rewrite_statement_text<'a>(
    database: &Database,
    stmt: &'a str,
) -> Result<std::borrow::Cow<'a, str>, (&'static str, String)> {
    use std::borrow::Cow;
    fn take<'a>(current: &mut Cow<'a, str>, rewritten: Option<String>) {
        if let Some(text) = rewritten {
            *current = Cow::Owned(text);
        }
    }

    // Comments are whitespace to PostgreSQL, and every parser downstream has
    // to see them that way or it reads prose as SQL. A production statement
    // carried a comment block explaining a rewrite, one line of which quoted
    // `IN (SELECT ...)`; the subquery extractor found that inside the comment
    // and tried to run `SELECT ...` — "cannot parse subquery 'SELECT ...'",
    // the ellipsis being literal prose. Stripped once here, at the one place
    // every statement passes through, rather than in each parser that scans
    // for a keyword. `recognize_query_purpose` already stripped comments to
    // *classify* a statement, but the text it carried onward kept them.
    let mut stmt: Cow<'a, str> = if stmt.contains("--") || stmt.contains("/*") {
        Cow::Owned(crate::core::rql::lexer_s1::strip_sql_comments(stmt))
    } else {
        Cow::Borrowed(stmt)
    };
    // Line breaks and tabs outside quotes made spaces, once, here
    // (`sql_scan::flatten_whitespace`): parsers downstream test for a keyword
    // followed by a space, and a statement laid out over lines (every
    // driver's catalogue query, most ORMs') failed where its one-line form
    // ran.
    if let Cow::Owned(flat) = crate::core::sql_scan::flatten_whitespace(&stmt) {
        stmt = Cow::Owned(flat);
    }
    // `"Report Id"`: a quoted name's spaces as the stand-in every reader
    // downstream takes whole (`sql_scan::spaced_identifiers`). Such a column
    // was refused at CREATE TABLE, because those readers cut it at the space.
    if let Some(text) = crate::core::sql_scan::spaced_identifiers(&stmt) {
        stmt = Cow::Owned(text);
    }
    // `search_text` (`core::search`): the type in a table's DDL, and
    // `search(...)` with its score, highlight and snippet in a query, before
    // anything below reads the statement.
    #[cfg(feature = "search")]
    {
        match crate::core::search::sql::rewrite_ddl(&stmt) {
            Some(Ok(text)) => stmt = Cow::Owned(text),
            Some(Err(reason)) => return Err(("0A000", reason)),
            None => {}
        }
        let searches = crate::core::search::sql::rewrite_query(database, &stmt);
        take(&mut stmt, searches);
    }
    // pgvector's type and operators (`rql::vector_sql`), first: nothing
    // below reads `<->` or `vector(3)`. Then a nearest-neighbour query over
    // an indexed column is given the conjunct its index answers.
    #[cfg(feature = "vector")]
    {
        let vectors = crate::core::rql::vector_sql::rewrite(&stmt);
        take(&mut stmt, vectors);
        let candidates = crate::core::rql::vector_sql::with_candidates(database, &stmt);
        take(&mut stmt, candidates);
    }
    // `pg_catalog.` qualifiers, `OPERATOR(pg_catalog.~)`, a byte-order
    // `COLLATE` and the visibility tests, as `psql` and drivers write them
    // (`sql_scan::catalog_syntax`).
    if let Cow::Owned(text) = crate::core::sql_scan::catalog_syntax(&stmt) {
        stmt = Cow::Owned(text);
    }
    // `(SELECT …) EXCEPT (SELECT …)` without the parentheses that group
    // nothing (`sql_scan::plain_branch_parentheses`).
    if let Cow::Owned(text) = crate::core::sql_scan::plain_branch_parentheses(&stmt) {
        stmt = Cow::Owned(text);
    }
    // The same for a query inside parentheses, `x IN ((SELECT 1) UNION
    // (SELECT 2))` (`sql_scan::nested_branch_parentheses`).
    if let Cow::Owned(text) = crate::core::sql_scan::nested_branch_parentheses(&stmt) {
        stmt = Cow::Owned(text);
    }
    // `INSERT INTO t (SELECT …)` and `CREATE TABLE t AS (SELECT …)`: the
    // query in parentheses, the same way (`sql_scan::source_query_parentheses`).
    if let Cow::Owned(text) = crate::core::sql_scan::source_query_parentheses(&stmt) {
        stmt = Cow::Owned(text);
    }
    // `SELECT 'a', 'b' FROM t WHERE … HAVING count(*) = 0`: the HAVING over
    // the filtered table as one group (`sql_scan::having_without_group`).
    if let Some(text) = crate::core::sql_scan::having_without_group(&stmt) {
        stmt = Cow::Owned(text);
    }
    // A scalar subquery in a join's ON, as a lateral join before it
    // (`sql_scan::scalar_subqueries_in_join_conditions`).
    if let Some(text) = crate::core::sql_scan::scalar_subqueries_in_join_conditions(&stmt) {
        stmt = Cow::Owned(text);
    }
    // `COUNT(DISTINCT(x))` and `pg_stat_all_tables` (`sql_scan::keyword_spellings`).
    if let Some(text) = crate::core::sql_scan::keyword_spellings(&stmt) {
        stmt = Cow::Owned(text);
    }
    // `timezone(zone, value)` is `value AT TIME ZONE zone` (`sql_scan::timezone_calls`).
    if let Some(text) = crate::core::sql_scan::timezone_calls(&stmt) {
        stmt = Cow::Owned(text);
    }
    // `(…)::regclass` of a computed name (`sql_scan::computed_reg_casts`).
    if let Some(text) = crate::core::sql_scan::computed_reg_casts(&stmt) {
        stmt = Cow::Owned(text);
    }
    // `v > 0 applied`: a bare alias after an expression (`sql_scan::bare_select_aliases`).
    if let Some(text) = crate::core::sql_scan::bare_select_aliases(&stmt) {
        stmt = Cow::Owned(text);
    }
    // `UPDATE … FROM a JOIN b ON c` as the comma form (`sql_scan::write_from_inner_joins`).
    if let Some(text) = crate::core::sql_scan::write_from_inner_joins(&stmt) {
        stmt = Cow::Owned(text);
    }
    // `ORDER BY <a constant item>` sorts nothing (`sql_scan::constant_order_terms`).
    if let Some(text) = crate::core::sql_scan::constant_order_terms(&stmt) {
        stmt = Cow::Owned(text);
    }
    // `(information_schema._pg_expandarray(a)).n` (`sql_scan::expand_array_calls`).
    if let Some(text) = crate::core::sql_scan::expand_array_calls(&stmt) {
        stmt = Cow::Owned(text);
    }
    // `"repository".is_private` read as `repository.is_private`: a quoted
    // qualifier that a plain name spells the same (`lateral::
    // unquote_plain_qualified`). Kept quoted, the correlated-EXISTS-in-OR
    // path did not find it (Gitea's issue search on MySQL).
    {
        let unquoted = crate::core::rql::lateral::unquote_lowercase_qualified(&stmt);
        if unquoted != stmt.as_ref() {
            stmt = Cow::Owned(unquoted);
        }
    }
    // `indkey[0]`: pg_index's vectors count from 0 (`sql_scan::vector_subscripts`).
    if let Some(text) = crate::core::sql_scan::vector_subscripts(&stmt) {
        stmt = Cow::Owned(text);
    }
    // `INSERT … RETURNING (xmax = 0) AS inserted` (`sql_scan::upsert_xmax`).
    if let Some(text) = crate::core::sql_scan::upsert_xmax(&stmt) {
        stmt = Cow::Owned(text);
    }
    // An explicit case-sensitive collation where it is no condition's
    // (`explicit_collations`): dropped where it changes nothing, refused
    // where the answer would silently ignore it.
    if let Some(text) = explicit_collations(database, &stmt).map_err(|e| ("0A000", e))? {
        stmt = Cow::Owned(text);
    }
    // `doc #>> ARRAY['a', '0']` as the path literal `doc #>> '{a,0}'`
    // (`sql_scan::json_path_arrays`), with bound values already in it.
    if let Cow::Owned(text) = crate::core::sql_scan::json_path_arrays(&stmt) {
        stmt = Cow::Owned(text);
    }
    // `x ILIKE ANY ('{…}')` as an OR of one match per pattern
    // (`sql_scan::like_quantified_arrays`).
    if let Cow::Owned(text) = crate::core::sql_scan::like_quantified_arrays(&stmt) {
        stmt = Cow::Owned(text);
    }
    // `x <<= ANY('{…}'::inet[])` and `'{…}'::text[]::inet[]`
    // (`sql_scan::quantified_array_operators`).
    if let Some(text) = crate::core::sql_scan::quantified_array_operators(&stmt) {
        stmt = Cow::Owned(text);
    }
    // `x IS JSON`, `corr(y, x)`, `ARRAY[[1, 2]]` and the rest of
    // `more_syntax`, before the ordered calls it may write.
    if let Some(text) = crate::core::rql::more_syntax::rewrite(&stmt) {
        stmt = Cow::Owned(text);
    }
    // `percentile_cont(f) WITHIN GROUP (ORDER BY x)` as the ordered call
    // (`sql_scan::within_group`).
    if let Cow::Owned(text) = crate::core::sql_scan::within_group(&stmt) {
        stmt = Cow::Owned(text);
    }
    // `indkey::text` and the other vector columns, spaced as PostgreSQL
    // prints them (`sql_scan::vector_columns_as_text`).
    let vectors = crate::core::sql_scan::vector_columns_as_text(&stmt);
    take(&mut stmt, vectors);
    // `pg_partition_tree('t'::regclass)` as the one leaf every table is
    // here (`rql::reg_casts::partition_tree`), before its argument is an oid.
    let relation_exists = |name: &str| {
        database.schema_view(name).is_some() || database.is_partitioned(name) || database.views.contains(name)
    };
    let tree = crate::core::rql::reg_casts::partition_tree(&stmt, &relation_exists)?;
    take(&mut stmt, tree);
    // `'t'::regclass`, `'int4'::regtype` and `to_regclass('t')` as the name
    // or oid they stand for (`rql::reg_casts`).
    let reg = crate::core::rql::reg_casts::rewrite_with_functions(
        &stmt,
        &|name: &str| database.schema_view(name).is_some() || database.views.contains(name),
        &|name: &str| database.types.contains(name) || database.domains.contains(name),
        &|name: &str| database.functions.may_hold(name),
    )?;
    take(&mut stmt, reg);
    // `ARRAY(SELECT …)` as the aggregate it is (`sql_scan::array_subqueries`).
    if let Cow::Owned(text) = crate::core::sql_scan::array_subqueries(&stmt) {
        stmt = Cow::Owned(text);
    }
    // `FROM t, (SELECT …) x` as a CROSS JOIN (`subquery::comma_derived_tables`).
    let comma = crate::core::rql::subquery::comma_derived_tables(&stmt);
    take(&mut stmt, comma);
    // `EXISTS (SELECT 1 WHERE c)`, with no FROM, as the truth value of `c`
    // (`sql_scan::from_less_exists`).
    let from_less = crate::core::sql_scan::from_less_exists(&stmt);
    take(&mut stmt, from_less);
    // `TABLE t` and `AS [NOT] MATERIALIZED` (`sql_scan::statement_shorthands`).
    if let Cow::Owned(text) = crate::core::sql_scan::statement_shorthands(&stmt) {
        stmt = Cow::Owned(text);
    }
    // `t TABLESAMPLE BERNOULLI (p)` as a sampled derived table
    // (`sql_scan::tablesample`).
    if let Some(text) = crate::core::sql_scan::tablesample(&stmt)? {
        stmt = Cow::Owned(text);
    }
    // `UPDATE … SET (a, b) = (…)` as one assignment per column
    // (`sql_scan::row_assignments`).
    if let Some(text) = crate::core::sql_scan::row_assignments(&stmt).map_err(|e| ("42601", e))? {
        stmt = Cow::Owned(text);
    }
    // A `WINDOW` clause's names written into each `OVER`
    // (`sql_scan::named_windows`).
    if let Some(text) = crate::core::sql_scan::named_windows(&stmt).map_err(|e| ("42P20", e))? {
        stmt = Cow::Owned(text);
    }
    // Unquoted names folded to lowercase, as PostgreSQL's lexer folds them,
    // before anything reads one: a CTE or derived table is materialised from
    // this text, and `jb.id AS ID` beside `ja.id` must be the second `id`
    // there as it is to the parsers (`sql_scan::fold_core_statement`).
    let folded = match crate::core::sql_scan::fold_core_statement(&stmt) {
        Cow::Owned(text) => Some(text),
        Cow::Borrowed(text) if text.len() != stmt.len() => Some(text.to_string()),
        Cow::Borrowed(_) => None,
    };
    take(&mut stmt, folded);
    // `DATE '2024-01-02'`: the cast it means, before any reader of a value
    // sees the prefix form (`sql_scan::typed_literals_as_casts`).
    let typed_literals = crate::core::sql_scan::typed_literals_as_casts(&stmt);
    take(&mut stmt, typed_literals);
    // `date_add(t, i)` as `(t)::timestamptz + (i)` (`sql_scan::date_add_as_arithmetic`).
    let date_add = crate::core::sql_scan::date_add_as_arithmetic(&stmt);
    take(&mut stmt, date_add);
    // `x = ANY (SELECT …)` as `x IN (SELECT …)`, `x <> ALL (…)` as `NOT IN`,
    // before the scalar substitution reads the subquery as a value
    // (`sql_scan::quantified_subqueries`).
    let quantified = crate::core::sql_scan::quantified_subqueries(&stmt).map_err(|e| ("0A000", e))?;
    take(&mut stmt, quantified);
    // A window function over a join: the same statement over a derived
    // table of the join's columns (`core::rql::window_join`). First, so a
    // DISTINCT over it is then a single-table one for `distinct_on`.
    // `JOIN … USING` and `NATURAL JOIN` as the ON joins they mean, with their
    // merged columns (`core::rql::join_using`). First: every join pass below
    // reads ON conditions.
    // `FROM (a JOIN b USING (id)) JOIN c …`: the join without its leading
    // parentheses (`core::rql::nested_join::unwrap_leading_group`).
    let unwrapped = crate::core::rql::nested_join::unwrap_leading_group(&stmt);
    take(&mut stmt, unwrapped);
    match crate::core::rql::join_using::rewrite_statement(&stmt, &|name| relation_column_names(database, name)) {
        Some(Ok(text)) => take(&mut stmt, Some(text)),
        Some(Err(refusal)) => return Err(refusal),
        None => {}
    }
    // ROLLUP, CUBE and GROUPING SETS as the UNION ALL of their grouping
    // sets' queries (`core::rql::grouping_sets`).
    match crate::core::rql::grouping_sets::rewrite_statement(&stmt) {
        Some(Ok(text)) => take(&mut stmt, Some(text)),
        Some(Err(refusal)) => return Err(refusal),
        None => {}
    }
    let window_join =
        crate::core::rql::window_join::rewrite_statement(&stmt, &|name| relation_column_names(database, name));
    take(&mut stmt, window_join);
    // A join operand that is an expression (`ON a.g = b.id::text`), computed
    // by a derived table standing in for its relation (`core::rql::join_on`).
    // After the window rewrite, whose inner query may hold the join.
    // A JOIN whose right side is a join (`LEFT JOIN a x INNER JOIN b y ON …
    // ON …`, NPoco's): the group as a derived table (`core::rql::nested_join`).
    let nested_join = crate::core::rql::nested_join::rewrite_statement(&stmt, &|name| relation_column_names(database, name));
    take(&mut stmt, nested_join);
    let join_on = crate::core::rql::join_on::rewrite_statement(&stmt, &|name| relation_column_names_carried(database, name));
    take(&mut stmt, join_on);
    // `DISTINCT ON` over a join or with an aggregate or a window: the same
    // statement over a derived table, before anything reads its table set
    // (`core::rql::distinct_on`).
    let distinct_on = crate::core::rql::distinct_on::rewrite_statement(&stmt);
    take(&mut stmt, distinct_on);
    // A grouped query sorted by an aggregate or a key that is no select
    // item, over a derived table that computes it (same module).
    let grouped_order = crate::core::rql::distinct_on::rewrite_grouped_order(&stmt);
    take(&mut stmt, grouped_order);

    // A quoted identifier holding a quote (`"a""b"`) is refused before
    // anything reads it: every reader below dropped the name at the first
    // inner quote, so `CREATE TABLE "t"" x ""y"` created `t`.
    if let Some(name) = crate::core::sql_scan::normalize_string_literals(&stmt)
        .ok()
        .and_then(|t| crate::core::sql_scan::identifier_with_doubled_quote(&t).map(str::to_string))
    {
        return Err((
            "0A000",
            format!("a quoted identifier containing a double quote is not supported yet: {}", name),
        ));
    }

    // `[name]` is SQL Server's quoting, read here as a name with brackets
    // in it ("relation 'featurevalues]' does not exist"): refused, saying
    // what to write.
    if let Some(name) = crate::core::sql_scan::tsql_bracket_name(&stmt) {
        let inner = name.trim_start_matches('[').trim_end_matches(']');
        return Err((
            "42601",
            format!(
                "{name} is SQL Server's quoting, and this connection reads PostgreSQL's: write \"{}\" \
                 (a table created over the SQL Server protocol keeps a dot in its name as U+2024, \
                 one dot leader, lowercased), or send the statement over the SQL Server protocol",
                inner.replace('.', "\u{2024}").to_lowercase()
            ),
        ));
    }

    // `INSERT INTO t WITH … SELECT …` puts its CTEs after the target; they are
    // moved to the front, where everything below expects a `WITH` to be.
    let hoisted = crate::core::rql::cte::hoist_insert_with(&stmt);
    take(&mut stmt, hoisted);
    Ok(stmt)
}

/// Runs one statement, materialising any `WITH` clause first.
///
/// The temporary tables a CTE materialises into are dropped on **every** exit
/// path, which is why this wraps the body rather than living inside it: DDL is
/// not transactional here, so a statement that fails part-way would otherwise
/// leave tables behind to collide with the next run, and the body returns early
/// in a dozen places.
/// `CREATE`, `DROP` and `ALTER TABLE` checked against the catalogue objects
/// kept above the engine: a table may not take a view's or a sequence's
/// name, `DROP TABLE` of a view is refused, a table views read is not
/// dropped from under them (or they go first with `CASCADE`), and a dropped
/// table's triggers and `OWNED BY` sequences go with it, in the DROP's own
/// transaction. `Ok(true)` when the statement was answered here.
///
/// Called on every path a table DDL statement takes: the statement path,
/// and a block's, which defers a `DROP TABLE` to its commit before the
/// statement path would see it.
async fn catalog_guards<S>(database: &Arc<Database>, state: &mut SessionState, stream: &mut S, stmt: &str) -> io::Result<bool>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let Some(ddl) = crate::core::rql::views::table_ddl(stmt) else {
        return Ok(false);
    };
    // A table's DDL is its owner's (`rql::privileges`).
    if let Some((code, message)) = privilege_statements::check(database, state, stmt).await {
        fail_statement(state, stream, code, &message).await?;
        return Ok(true);
    }
    if database.has_table(crate::core::rql::sequence_catalog::SEQUENCE_TABLE)
        && sequence_statements::guard_table_ddl(database, state, stream, stmt, &ddl).await?
    {
        return Ok(true);
    }
    if database.has_table(crate::core::rql::views::VIEW_TABLE)
        && view_statements::guard_table_ddl(database, state, stream, stmt, ddl.clone()).await?
    {
        return Ok(true);
    }
    // A dropped relation's owner and grants go with it, in its transaction:
    // kept, a table created later under the name took them over.
    if database.has_table(crate::core::rql::privileges::ACL_TABLE)
        && let crate::core::rql::views::TableDdl::Drop { names, .. } = &ddl
    {
        for name in names {
            let filter = format!("relation = {}", crate::auth::quote(name));
            if let Err(e) = crate::core::rql::privileges::delete_where(database, &filter, state.current_tx()).await {
                fail_statement(state, stream, sqlstate_for(&e), &e).await?;
                return Ok(true);
            }
        }
    }
    // Its row-level security policies too (R3).
    if database.has_table(crate::core::rql::policies::POLICY_TABLE)
        && let crate::core::rql::views::TableDdl::Drop { names, .. } = &ddl
    {
        for name in names {
            if let Err(e) = crate::core::rql::policies::remove(database, name, None, state.current_tx()).await {
                fail_statement(state, stream, sqlstate_for(&e), &e).await?;
                return Ok(true);
            }
        }
    }
    // A dropped parent's or partition's rows in the partition catalogue.
    if database.has_table(crate::core::rql::declared_partitions::PART_TABLE)
        && let crate::core::rql::views::TableDdl::Drop { names, .. } = &ddl
        && let Err(e) = crate::core::rql::declared_partitions::forget(database, names, state.current_tx()).await
    {
        fail_statement(state, stream, sqlstate_for(&e), &e).await?;
        return Ok(true);
    }
    if database.has_table(crate::core::rql::triggers::TRIGGER_TABLE)
        && let crate::core::rql::views::TableDdl::Drop { names, .. } = &ddl
    {
        for name in names {
            if let Err(e) = crate::core::rql::triggers::remove_table(database, name, state.current_tx()).await {
                fail_statement(state, stream, sqlstate_for(&e), &e).await?;
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// [`execute_single_statement_unscoped`], with this session's sequence values
/// in reach of the statement's expressions (`nextval`, `currval`, a `DEFAULT
/// nextval(…)`), and a sequence's reservation written ahead after it.
async fn execute_single_statement<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    stmt: &str,
    result_formats: &[i16],
    omit_description: bool,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // A relation this statement creates is owned by its creator.
    let creating = if state.view_internal {
        None
    } else {
        privilege_statements::about_to_create(database, state, stmt).await
    };
    let scope = crate::core::rql::sequence::session::Scope {
        database: database.id,
        values: state.sequence_values.clone(),
    };
    // Who runs it, for the ledger's statements and a vault's read audit
    // (`ledger_hooks::session`).
    let who = (state.principal.name.clone(), state.principal.superuser);
    let ran = crate::core::ledger_hooks::with_session(
        who.0,
        who.1,
        crate::core::rql::sequence::session::scoped(
            scope,
            describing(
                database,
                stmt,
                Box::pin(execute_single_statement_unscoped(database, state, stream, stmt, result_formats, omit_description)),
            ),
        ),
    )
    .await;
    crate::core::rql::sequence_catalog::flush(database).await;
    if !state.view_internal {
        temp_tables::end_of_transaction(database, state).await;
    }
    if let Some(name) = creating
        && ran.is_ok()
        && !state.statement_failed
    {
        privilege_statements::record_owner(database, state, &name).await;
    }
    if ran.is_ok() && !state.statement_failed && let Some(ddl) = crate::core::rql::views::table_ddl(stmt) {
        trigger_exec::after_table_ddl(database, state.current_tx(), &ddl).await;
        declared_partition_statements::after_table_ddl(database, state.current_tx(), &ddl).await;
    }
    ran
}

async fn execute_single_statement_unscoped<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    stmt: &str,
    result_formats: &[i16],
    // Under the extended protocol a `RowDescription` belongs to `Describe`,
    // never to `Execute` — sending it from both left the client reading two
    // descriptions for one result and reporting a protocol violation.
    omit_description: bool,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // A statement run for another (a trigger's body, a view's query, a
    // `PREPARE`d text) is a client's text too, and meets the guard here.
    if let Some((code, message)) = catalogue_guard(state, stmt) {
        return fail_statement(state, stream, code, &message).await;
    }
    // The operator's deny-list and the features off for this database
    // (licensed hook; nothing is checked by default), before anything else
    // answers the statement (COPY, PREPARE, the privilege gate), so a
    // refused statement is refused the same way whatever would have
    // handled it. The engine's own statements (view and trigger
    // catalogues, dumps) are not the session's, and are not held to it.
    if !state.view_internal && !state.system_catalog && !state.system_statement {
        let ctx = crate::core::policy_hooks::SessionContext {
            role: &state.principal.name,
            database: &database.name,
            protocol: "pgwire",
            superuser: state.principal.superuser,
        };
        if let Err(e) = crate::core::policy_hooks::check_statement(&ctx, stmt) {
            let (code, message) = crate::core::policy_hooks::refusal_parts(&e);
            let code = code.to_string();
            return fail_statement(state, stream, &code, message).await;
        }
    }
    // A prepared keyed write whose text for the executor is learned
    // (`learned_write`): handed over from here, past everything below.
    // Only for the statement it was learned for: one the engine runs on
    // the way (a catalogue's upkeep) comes through here as well.
    if state.learned_write.as_ref().is_some_and(|(watched, _, _)| watched == stmt)
        && let Some((_, kind, text)) = state.learned_write.take()
    {
        return run_learned_write(database, state, stream, stmt, kind, text, result_formats, omit_description).await;
    }
    if let Some(capture) = state.write_capture.as_mut() {
        capture.entered(stmt);
    }
    // sqlx's query for where a result's columns come from, answered from the
    // tables with the record array it reads (`column_origins`), as written:
    // the passes below make its `VALUES` list a derived table.
    if let Some(pairs) = column_origins::sqlx_origin_pairs(stmt) {
        return column_origins::answer(database, stream, &pairs, omit_description).await;
    }
    // sqlx's query for a type it does not know by OID (a `tsvector`, an
    // enum), whose record array the engine cannot make (`type_resolver`).
    if let Some(query) = type_resolver::sqlx_type_lookup(stmt) {
        return match type_resolver::lookup(database, state, &query).await? {
            Ok(rows) => type_resolver::send(stream, &rows, omit_description).await,
            Err(e) => fail_statement(state, stream, sqlstate_for(&e), &e).await,
        };
    }
    // `pg_dump`'s catalogue queries, answered from the catalogue model
    // (`pg_dump`): only in its session, which turned `synchronize_seqscans`
    // off as it connected.
    if pg_dump::is_dump_session(state)
        && let Some(kind) = pg_dump::recognize(stmt)
    {
        return pg_dump::answer(database, state, stream, stmt, kind, omit_description).await;
    }
    // `PREPARE`, `EXECUTE`, `DEALLOCATE` (`sql_prepare`): before any
    // rewrite, which would act on a `PREPARE`'s statement as if it ran now.
    if let Some(parsed) = sql_prepare::parse(stmt) {
        return run_sql_prepare(database, state, stream, parsed, result_formats, omit_description).await;
    }
    // `ALTER INDEX [IF EXISTS] a RENAME TO b`: an index's name is the
    // database's, so its table is found first, and the rename is that
    // table's (`ALTER TABLE t RENAME INDEX a TO b`). It was "syntax error
    // or unsupported query".
    if let Some(parsed) = crate::core::rql::lexer_alter::parse_alter_index_rename(stmt) {
        let (from, if_exists, to) = match parsed {
            Ok(parts) => parts,
            Err(message) => return fail_statement(state, stream, "42601", &message).await,
        };
        let mut table: Option<String> = None;
        database.each_schema(|name, schema| {
            // A declared index, a key's, the primary key's, or the one a
            // UNIQUE column carries under its table's and its own name.
            let holds = schema.secondary_indexes.iter().any(|i| !i.is_deleted && i.name.eq_ignore_ascii_case(&from))
                || schema.unique_keys.iter().any(|k| !k.is_deleted && k.name.eq_ignore_ascii_case(&from))
                || crate::core::rql::unique_key::primary_key_of_named(schema, name)
                    .is_some_and(|key| key.name.eq_ignore_ascii_case(&from))
                || schema.fields.iter().any(|f| {
                    !f.is_deleted
                        && f.is_unique
                        && crate::core::rql::unique_key::implicit_key_name(name, &f.name).eq_ignore_ascii_case(&from)
                });
            if table.is_none() && holds {
                table = Some(name.to_string());
            }
        });
        let Some(table) = table else {
            if if_exists {
                crate::core::notice::push("NOTICE", "00000", format!("relation \"{from}\" does not exist, skipping"));
                return send_command_complete(stream, "ALTER INDEX").await;
            }
            return fail_statement(state, stream, "42P01", &format!("relation \"{from}\" does not exist")).await;
        };
        let quote = |name: &str| format!("\"{}\"", name.replace('"', "\"\""));
        let rename = format!("ALTER TABLE {} RENAME INDEX {} TO {}", quote(&table), quote(&from), quote(&to));
        return match Box::pin(view_statements::run_internal_ddl(database, state, &rename)).await? {
            Ok(_) => send_command_complete(stream, "ALTER INDEX").await,
            Err(message) => {
                let code = sqlstate_for(&message);
                fail_statement(state, stream, code, &message).await
            }
        };
    }
    // `pg_advisory_lock` and its family (`advisory`): taken here, as the
    // statement runs, and answered as the constant it returns.
    if let Some(call) = advisory::call(stmt) {
        let value = match call {
            Ok(call) => advisory::run(&state.advisory, database.id, call, state.transaction.is_some()).await,
            Err(e) => Err(e),
        };
        return match value {
            Ok(value) => {
                let answer = advisory::shape(stmt)
                    .unwrap_or_default()
                    .replacen("SELECT TRUE ", &format!("SELECT {value} "), 1)
                    .replacen("SELECT '' ", &format!("SELECT {value} "), 1)
                    .replacen("SELECT 1 ", &format!("SELECT {value} "), 1);
                Box::pin(execute_single_statement_unscoped(database, state, stream, &answer, result_formats, omit_description)).await
            }
            Err(message) => fail_statement(state, stream, "42883", &message).await,
        };
    }
    // A table this block has dropped is gone to the block (its drop runs at
    // the commit): read, written or altered, it does not exist, as in
    // PostgreSQL. It was still readable, and n8n's later migrations in the
    // same transaction saw it.
    let without_dropped;
    let mut stmt = stmt;
    if let Some(root) = state.transaction.as_ref().map(|t| t.id) {
        let pending = database.block_drops_pending(root);
        if !pending.is_empty()
            && let Some(name) = names_a_dropped_relation(stmt, &pending)
        {
            return fail_statement(state, stream, "42P01", &format!("relation \"{name}\" does not exist")).await;
        }
        // `to_regclass('t')` of one of them: NULL, as for any table that is
        // not there (n8n asks before it creates the table again).
        if !pending.is_empty()
            && let Some(text) = to_regclass_of_dropped(stmt, &pending)
        {
            without_dropped = text;
            stmt = &without_dropped;
        }
    }
    // `ALTER TABLE t ADD COLUMN c SERIAL`: its sequence, then the column
    // defaulting to it (`lexer_alter::serial_add_column`). Both as the
    // block's own DDL, so a ROLLBACK takes them back together.
    if let Some((sequence, alter)) = crate::core::rql::lexer_alter::serial_add_column(stmt) {
        for sql in [sequence.as_str(), alter.as_str()] {
            if let Err(message) = Box::pin(view_statements::run_internal_ddl(database, state, sql)).await? {
                let code = sqlstate_for(&message);
                return fail_statement(state, stream, code, &message).await;
            }
        }
        return send_command_complete(stream, "ALTER TABLE").await;
    }
    // `ADD CONSTRAINT c PRIMARY KEY USING INDEX i` (n8n, pg_dump): the
    // constraint over the unique index's columns, the index it supersedes
    // dropped first, both as the block's own DDL.
    if let Some((table, others, constraints)) = crate::core::rql::lexer_alter::using_index_constraint(stmt) {
        let quote = |n: &str| format!("\"{}\"", n.replace('"', "\"\""));
        // Every index named, read before anything runs: a missing one fails
        // the statement before any of its actions is applied.
        let mut statements: Vec<String> = others.into_iter().collect();
        for (name, kind, index) in &constraints {
            let columns = database.schema_view(&table).and_then(|view| {
                view.schema()
                    .unique_keys
                    .iter()
                    .find(|k| !k.is_deleted && k.from_index && k.name.eq_ignore_ascii_case(index))
                    .map(|k| {
                        k.columns
                            .iter()
                            .map(|c| crate::core::rql::collation::companion_of(c).map_or_else(|| c.clone(), |(base, _)| base.to_string()))
                            .collect::<Vec<_>>()
                    })
            });
            let Some(columns) = columns else {
                return fail_statement(state, stream, "42704", &format!("index \"{index}\" does not exist")).await;
            };
            let cols = columns.iter().map(|c| quote(c)).collect::<Vec<_>>().join(", ");
            statements.push(format!("DROP INDEX {}", quote(index)));
            statements.push(format!("ALTER TABLE {} ADD CONSTRAINT {} {kind} ({cols})", quote(&table), quote(name)));
        }
        for sql in &statements {
            if let Err(message) = Box::pin(view_statements::run_internal_ddl(database, state, sql)).await? {
                let code = sqlstate_for(&message);
                return fail_statement(state, stream, code, &message).await;
            }
        }
        return send_command_complete(stream, "ALTER TABLE").await;
    }
    // `DO $$ … $$`: a PL/pgSQL block run once (`trigger_exec::run_do`).
    if let Some(parsed) = trigger_exec::parse_do(stmt) {
        let outcome = match parsed {
            Ok(body) => trigger_exec::run_do(database, state, &body).await?,
            Err(e) => Err(e),
        };
        return match outcome {
            Ok(()) => send_command_complete(stream, "DO").await,
            Err((code, message)) => fail_statement(state, stream, &code, &message).await,
        };
    }

    // `SELECT i.indkey`: printed as an int2vector (`sql_scan::vector_outputs`).
    // The client's statement only: the engine's own reruns of a statement
    // (a lateral's outer rows) read the column as the array it is.
    let vector_text = crate::core::sql_scan::vector_outputs(stmt);
    let stmt = vector_text.as_deref().unwrap_or(stmt);
    // `ctid IN (SELECT ctid …)`: the same rows, by key (`rql::row_address`).
    let keyed = crate::core::rql::row_address::rewrite(database, stmt);
    let stmt = keyed.as_deref().unwrap_or(stmt);
    // `xmin` (`rql::row_version`): the tables read get their hidden version
    // column, `xmin` reads it, and each UPDATE of such a table moves it.
    if let Err(e) = crate::core::rql::row_version::ensure(database, stmt).await {
        return fail_statement(state, stream, "XX000", &e).await;
    }
    let versioned_reads = crate::core::rql::row_version::rewrite_reads(database, stmt);
    let stmt = versioned_reads.as_deref().unwrap_or(stmt);
    let versioned_writes = crate::core::rql::row_version::rewrite_updates(database, stmt);
    let stmt = versioned_writes.as_deref().unwrap_or(stmt);
    // A row lock inside an `EXISTS` read as an aggregate
    // (`sql_scan::subquery_lock_clauses`), when `xmin` guards the row.
    let unlocked = if versioned_reads.is_some() { crate::core::sql_scan::subquery_lock_clauses(stmt) } else { None };
    let stmt = unlocked.as_deref().unwrap_or(stmt);
    // `SELECT … FROM a x LEFT JOIN b y ON … FOR UPDATE OF x` (Hibernate's
    // pessimistic lock on an entity fetched with a collection, Keycloak's
    // realm delete): the join has no row locks of its own, so each locked
    // table's rows are locked by key first, in the session's transaction,
    // and the join runs without the clause (`join_lock_split`).
    let mut join_locked = join_lock_split(database, stmt);
    if let Some((locks, plain)) = &mut join_locked {
        // A `SKIP LOCKED` split reads its keys from its lock statement, so
        // that one runs outside a block too (it takes and frees its locks
        // there, skipping what another transaction holds).
        let mut keys: Vec<Option<Vec<String>>> = vec![None; locks.len()];
        for (n, lock) in locks.iter().enumerate() {
            let reads_keys = plain.contains(&locked_keys_mark(n));
            let tx = state.current_tx();
            if tx.is_none() && !reads_keys {
                continue;
            }
            let Some(purpose) = recognize_query_purpose(lock) else { continue };
            let response = match tx {
                Some(tx) => crate::core::rql::executor::execute_in_txn(purpose, database.clone(), tx).await,
                None => crate::core::rql::executor::execute(purpose, database.clone()).await,
            };
            if response.first() == Some(&3) {
                let message = String::from_utf8_lossy(&response[1..]).to_string();
                return fail_statement(state, stream, sqlstate_for(&message), &message).await;
            }
            if reads_keys {
                let rows = match response.first() {
                    Some(2) => crate::core::row::row::vec_into_rows(&response[1..]).unwrap_or_default(),
                    _ => Vec::new(),
                };
                let mut taken = Vec::with_capacity(rows.len());
                for row in &rows {
                    let Some(column) = row.columns.first() else { continue };
                    match crate::core::rql::subquery::value_to_literal(&column.column_type, column.data.into_slice()) {
                        Some(literal) => taken.push(literal),
                        None => {
                            return fail_statement(state, stream, "0A000", "FOR UPDATE SKIP LOCKED in a derived table over a key of this type is not supported").await;
                        }
                    }
                }
                keys[n] = Some(taken);
            }
        }
        *plain = with_locked_keys(plain, &keys);
    }
    let stmt = join_locked.as_ref().map_or(stmt, |(_, plain)| plain.as_str());
    // The text-only rewrites, shared with the native protocol
    // (`rewrite_statement_text`).
    let search_width = show_parameter(state, "hnsw.ef_search")
        .and_then(|v| v.trim().trim_matches('\'').parse::<usize>().ok())
        .filter(|w| (1..=1000).contains(w))
        .unwrap_or(0);
    let rewritten = match crate::core::vector::with_search_width(search_width, || rewrite_statement_text(database, stmt)) {
        Ok(text) => text,
        Err((code, message)) => {
            fail_statement(state, stream, code, &message).await?;
            return Ok(());
        }
    };
    let stmt = rewritten.as_ref();
    // `current_user`, `current_setting(…)` and the other values of this
    // session, as literals (`session_values`).
    // The ACL only for a statement that asks about privileges.
    let acl = match session_values::names_privilege_function(stmt) {
        true => crate::core::rql::privileges::load_shared(database, state.current_tx()).await.ok(),
        false => None,
    };
    let with_session = match session_rewrite(state, stmt, acl.as_deref().map(Vec::as_slice), database) {
        Ok(text) => text,
        Err((code, message)) => {
            fail_statement(state, stream, code, &message).await?;
            return Ok(());
        }
    };
    // A privilege answer is baked in as TRUE or FALSE, and a GRANT changes
    // it: no parse of this text is learned for the original's sake.
    if acl.is_some() && with_session.is_some() {
        crate::core::rql::prepared::note_rewritten();
    }
    let stmt = with_session.as_deref().unwrap_or(stmt);
    // Enum types (`user_types`): a column, a cast and an `ORDER BY` of one
    // in their stored form, read in this statement's transaction so a type
    // the block created is seen.
    let with_types = match crate::core::rql::user_types::rewrite(database, stmt, state.current_tx()).await {
        Ok(text) => text,
        Err((code, message)) => {
            fail_statement(state, stream, code, &message).await?;
            return Ok(());
        }
    };
    let stmt = with_types.as_deref().unwrap_or(stmt);
    // `obj_description` / `col_description` from the stored comments.
    let with_comments = if crate::core::sql_scan::contains_ignore_ascii_case(stmt, b"_description") {
        let comments = crate::core::rql::comments::load(database, state.current_tx()).await;
        crate::core::rql::comments::rewrite_calls(stmt, database, &comments)
    } else {
        None
    };
    let stmt = with_comments.as_deref().unwrap_or(stmt);

    // Temporary tables (`temp_tables`): created here, and every reference to
    // one written as its real name before anything else reads the text.
    // TEMPORARY on the database, PUBLIC's until revoked from it.
    if !state.view_internal
        && let Some((code, message)) = privilege_statements::schema_create_gate(database, state, stmt).await
    {
        fail_statement(state, stream, code, &message).await?;
        return Ok(());
    }
    if temp_tables::handle_create(database, state, stream, stmt).await? {
        return Ok(());
    }
    {
        let lower = stmt.trim().trim_end_matches(';').to_ascii_lowercase();
        let words: Vec<&str> = lower.split_whitespace().collect();
        match words.as_slice() {
            ["discard", "all"] if state.transaction.is_none() => {
                temp_tables::drop_all(database, state).await;
                *state.sequence_values.lock().unwrap_or_else(|e| e.into_inner()) = Default::default();
            }
            ["discard", "temp" | "temporary"] => temp_tables::drop_all(database, state).await,
            ["discard", "sequences"] => {
                *state.sequence_values.lock().unwrap_or_else(|e| e.into_inner()) = Default::default();
            }
            _ => {}
        }
    }
    let temp_rewritten;
    let stmt = match temp_tables::rewrite(&state.temp_tables, stmt) {
        Some(text) => {
            crate::core::rql::prepared::note_rewritten();
            temp_rewritten = text;
            temp_rewritten.as_str()
        }
        None => stmt,
    };
    // `ALTER VIEW v OWNER TO r` and `ALTER SEQUENCE s OWNER TO r`, which
    // `pg_dump` writes after each: the privilege statement they are, before
    // the view and sequence statements, which read only their own `ALTER`
    // forms and refused these ("ALTER VIEW supports only RENAME TO here").
    // Declarative partitioning (`rql::declared_partitions`): its own
    // statements, then what a parent is asked besides its rows (DDL carried
    // to its partitions; a trigger or a policy, which it does not take).
    #[cfg(feature = "logical_replication")]
    if let Some(parsed) = crate::core::rql::publications::parse(stmt) {
        return Box::pin(logical_replication::handle_publication(database, state, stream, parsed)).await;
    }
    if let Some(parsed) = crate::core::rql::declared_partitions::parse_statement(stmt) {
        let parsed = match parsed {
            Ok(statement) if !state.view_internal => match privilege_statements::check(database, state, stmt).await {
                Some((code, message)) => Err((code, message)),
                None => Ok(statement),
            },
            other => other,
        };
        return match parsed {
            Ok(statement) => Box::pin(declared_partition_statements::handle_statement(database, state, stream, statement)).await,
            Err((code, message)) => fail_statement(state, stream, code, &message).await,
        };
    }
    if !state.partition_internal
        && database.has_table(crate::core::rql::declared_partitions::PART_TABLE)
        && crate::core::rql::declared_partitions::may_name_a_parent(database, stmt).await
        && Box::pin(declared_partition_statements::intercept(database, state, stream, stmt)).await?
    {
        return Ok(());
    }
    // `DROP INDEX` names an index, not its table: one a parent made is
    // carried to its partitions and leaves the parent's recipe.
    if !state.partition_internal
        && database.has_table(crate::core::rql::declared_partitions::PART_TABLE)
        && crate::core::rql::declared_partitions::dropped_indexes(stmt).is_some()
        && Box::pin(declared_partition_statements::drop_parent_index(database, state, stream, stmt)).await?
    {
        return Ok(());
    }
    // Row-level security (R3): policies, and switching it on a table.
    if (crate::core::sql_scan::contains_ignore_ascii_case(stmt, b"POLICY")
        || crate::core::sql_scan::contains_ignore_ascii_case(stmt, b"ROW LEVEL SECURITY"))
        && let Some(parsed) = crate::core::rql::policies::parse_policy_statement(stmt)
    {
        return privilege_statements::handle_policy_statement(database, state, stream, parsed).await;
    }
    if crate::core::sql_scan::contains_ignore_ascii_case(stmt, b" OWNER TO ")
        && {
            let head: Vec<String> = stmt.split_whitespace().take(3).map(str::to_ascii_uppercase).collect();
            head.first().is_some_and(|w| w == "ALTER")
                && matches!(head.get(1).map(String::as_str), Some("VIEW" | "SEQUENCE" | "MATERIALIZED"))
        }
        && let Some(parsed) = crate::core::rql::privileges::parse_privilege_statement(stmt)
    {
        return privilege_statements::handle_privilege_statement(database, state, stream, parsed).await;
    }
    // Views (`core::rql::views`): their own statements are answered here,
    // table DDL is checked against them, and a statement reading one is
    // given its query as a derived table, before anything else plans it.
    // A view and a sequence are answered here, before the privilege check
    // a table's CREATE passes: making one needs CREATE on the schema too.
    if let Some((code, message)) = privilege_statements::schema_create_gate(database, state, stmt).await {
        return fail_statement(state, stream, code, &message).await;
    }
    if let Some(parsed) = crate::core::rql::views::parse_view_statement(stmt) {
        return view_statements::handle_view_statement(database, state, stream, parsed).await;
    }
    if let Some(parsed) = crate::core::rql::sequence_catalog::parse_sequence_statement(stmt) {
        return sequence_statements::handle_sequence_statement(database, state, stream, parsed).await;
    }
    // Functions, procedures, types, domains and triggers: their owners'
    // (R1), checked here because they are answered before `check`.
    if let Some((code, message)) = privilege_statements::object_ddl_gate(database, state, stmt).await {
        return fail_statement(state, stream, code, &message).await;
    }
    if let Some(parsed) = crate::core::rql::user_types::parse_type_statement(stmt) {
        // Boxed, as each rare statement's handler below and in
        // `execute_single_statement_inner` is: held inline, the largest of
        // them (14 to 24 KB) set the size of every text statement's future,
        // which is allocated and copied whole several times a statement.
        return Box::pin(type_statements::handle_type_statement(database, state, stream, parsed)).await;
    }
    if let Some(parsed) = crate::core::rql::domains::parse_domain_statement(stmt) {
        return Box::pin(type_statements::handle_domain_statement(database, state, stream, parsed)).await;
    }
    if let Some(parsed) = crate::core::rql::functions::parse_routine_statement(stmt) {
        return routine_statements::handle_routine_statement(database, state, stream, parsed).await;
    }
    if let Some(parsed) = crate::core::rql::triggers::parse_trigger_statement(stmt) {
        return trigger_exec::handle_trigger_statement(database, state, stream, parsed).await;
    }
    if let Some(parsed) = crate::core::rql::privileges::parse_privilege_statement(stmt) {
        return privilege_statements::handle_privilege_statement(database, state, stream, parsed).await;
    }
    if let Some(parsed) = crate::core::rql::merge::parse_merge(stmt) {
        return match parsed {
            Ok(merge) => merge_exec::run_merge(database, state, stream, merge, result_formats, omit_description).await,
            Err((code, message)) => fail_statement(state, stream, code, &message).await,
        };
    }
    // `EXPLAIN [ANALYZE] …` (`explain`).
    if let Some(parsed) = explain::parse_explain(stmt) {
        return match parsed {
            Ok(statement) => explain::run_explain(database, state, stream, statement, omit_description).await,
            Err((code, message)) => fail_statement(state, stream, code, &message).await,
        };
    }
    // `LISTEN`, `UNLISTEN`, `NOTIFY`, `SELECT pg_notify(…)` (`notify`).
    if let Some(parsed) = notify::parse_notify_statement(stmt) {
        let function_form = stmt.trim_start().get(..6).is_some_and(|w| w.eq_ignore_ascii_case("SELECT"));
        return match parsed {
            Ok(statement) => notify::run(database, state, stream, statement, function_form, omit_description).await,
            Err((code, message)) => fail_statement(state, stream, code, &message).await,
        };
    }
    // `COPY … FROM STDIN` / `TO STDOUT` (`copy`).
    if let Some(parsed) = copy::parse_copy(stmt) {
        return match parsed {
            Ok(mut statement) => {
                if database.has_table(crate::core::rql::declared_partitions::PART_TABLE)
                    && let Err((code, message)) =
                        declared_partition_statements::copy_of_parent(database, state, &mut statement).await
                {
                    return fail_statement(state, stream, &code, &message).await;
                }
                copy::run_copy(database, state, stream, statement).await
            }
            Err((code, message)) => fail_statement(state, stream, code, &message).await,
        };
    }
    // Table DDL checked against views, sequences and triggers
    // (`catalog_guards`).
    if !state.view_internal && catalog_guards(database, state, stream, stmt).await? {
        return Ok(());
    }
    // A PL/pgSQL function with more to its body than a RETURN, called with
    // constant arguments: run first, its value in the call's place.
    let plpgsql_ran;
    let stmt = match trigger_exec::run_plpgsql_calls(database, state, stmt).await? {
        Ok(None) => stmt,
        Ok(Some(text)) => {
            crate::core::rql::prepared::note_rewritten();
            plpgsql_ran = text;
            plpgsql_ran.as_str()
        }
        Err((code, message)) => {
            fail_statement(state, stream, &code, &message).await?;
            return Ok(());
        }
    };
    let prepared_sequences;
    // Checked as the session's role, unless it administers or this is the
    // engine's own statement (a view's or a routine's expansion).
    let sequence_role = (!state.principal.may_administer() && !state.view_internal).then_some(state.principal.name.as_str());
    let stmt = match sequence_statements::prepare_statement(database, state.current_tx(), stmt, sequence_role).await {
        Ok(None) => stmt,
        Ok(Some(text)) => {
            crate::core::rql::prepared::note_rewritten();
            prepared_sequences = text;
            prepared_sequences.as_str()
        }
        Err((code, message)) => {
            fail_statement(state, stream, code, &message).await?;
            return Ok(());
        }
    };
    // A call of a `CREATE FUNCTION` function, as its body
    // (`rql::functions`), before views are expanded: a body may read one.
    let inlined_calls;
    let stmt = match crate::core::rql::functions::inline_calls(database, stmt, state.current_tx(), sequence_role, sequence_role.is_some()).await {
        Ok(None) => stmt,
        Ok(Some(text)) => {
            crate::core::rql::prepared::note_rewritten();
            match rewrite_statement_text(database, &text) {
                Ok(again) => {
                    inlined_calls = again.into_owned();
                    inlined_calls.as_str()
                }
                Err((code, message)) => {
                    fail_statement(state, stream, code, &message).await?;
                    return Ok(());
                }
            }
        }
        Err((code, message)) => {
            fail_statement(state, stream, code, &message).await?;
            return Ok(());
        }
    };
    // A non-superuser's privileges on what the statement names, views as
    // views (`rql::privileges`).
    if crate::core::rql::views::table_ddl(stmt).is_none()
        && !state.partition_internal
        && let Some((code, message)) = privilege_statements::check(database, state, stmt).await
    {
        fail_statement(state, stream, code, &message).await?;
        return Ok(());
    }
    // SECURITY DEFINER functions, left as calls above: checked as their
    // owners, then put in (R2).
    let inlined_definers;
    let stmt = if sequence_role.is_some() {
        if let Some((code, message)) = privilege_statements::definer_refusal(database, state, stmt).await {
            fail_statement(state, stream, code, &message).await?;
            return Ok(());
        }
        match crate::core::rql::functions::inline_calls(database, stmt, state.current_tx(), None, false).await {
            Ok(None) => stmt,
            Ok(Some(text)) => match rewrite_statement_text(database, &text) {
                Ok(again) => {
                    inlined_definers = again.into_owned();
                    inlined_definers.as_str()
                }
                Err((code, message)) => {
                    fail_statement(state, stream, code, &message).await?;
                    return Ok(());
                }
            },
            Err((code, message)) => {
                fail_statement(state, stream, code, &message).await?;
                return Ok(());
            }
        }
    } else {
        stmt
    };
    // `pg_get_viewdef(view)` as the view's query (`views::viewdef_calls`).
    let with_viewdefs = match crate::core::rql::views::viewdef_calls(database, stmt, state.current_tx()).await {
        Ok(text) => text,
        Err((code, message)) => {
            fail_statement(state, stream, code, &message).await?;
            return Ok(());
        }
    };
    let stmt = with_viewdefs.as_deref().unwrap_or(stmt);
    let expanded_views;
    let stmt = if database.has_table(crate::core::rql::views::VIEW_TABLE) {
        let options = crate::core::rql::views::ExpandOptions {
            writing_materialized: state.refreshing_materialized.as_deref(),
        };
        match crate::core::rql::views::expand(database, stmt, state.current_tx(), options).await {
            Ok(None) => stmt,
            Ok(Some(text)) => {
                crate::core::rql::prepared::note_rewritten();
                // A function a view's query calls is put in here: the view's
                // text is new to this statement, and its calls were not there
                // when the statement's own were put in. As the view's, not
                // the reader's: EXECUTE is not asked of who reads the view.
                let text = match crate::core::rql::functions::inline_calls(database, &text, state.current_tx(), None, false).await {
                    Ok(Some(inlined)) => inlined,
                    Ok(None) => text,
                    Err((code, message)) => {
                        fail_statement(state, stream, code, &message).await?;
                        return Ok(());
                    }
                };
                // Through the rewrites again: the derived tables are new text.
                match rewrite_statement_text(database, &text) {
                    Ok(again) => {
                        expanded_views = again.into_owned();
                        expanded_views.as_str()
                    }
                    Err((code, message)) => {
                        fail_statement(state, stream, code, &message).await?;
                        return Ok(());
                    }
                }
            }
            Err((code, message)) => {
                fail_statement(state, stream, code, &message).await?;
                return Ok(());
            }
        }
    } else {
        stmt
    };
    // Read here: the role's name is borrowed from the session, which the
    // partition rewrite below takes whole.
    let role_scoped = sequence_role.is_some();
    // A partitioned parent (`rql::declared_partitions`), after the views: a
    // view may read one. A read becomes the partitions its WHERE can reach,
    // a write is routed to them.
    let partition_text;
    let stmt = if database.has_table(crate::core::rql::declared_partitions::PART_TABLE)
        && crate::core::rql::declared_partitions::may_name_a_parent(database, stmt).await
    {
        use declared_partition_statements::Rewrite;
        match Box::pin(declared_partition_statements::rewrite(database, state, stmt)).await? {
            Ok(Rewrite::Unchanged) => stmt,
            Ok(Rewrite::Text(text)) => {
                // The partition is named by this execution's key: the next
                // one's may be in another, where a template learned from
                // this text wrote nothing and said `UPDATE 0`.
                if let Some(capture) = state.write_capture.as_mut() {
                    *capture = learned_write::Capture::Spoiled;
                }
                partition_text = text;
                partition_text.as_str()
            }
            Ok(Rewrite::Many { statements, verb, counted }) => {
                return Box::pin(declared_partition_statements::run_many(
                    database,
                    state,
                    stream,
                    statements,
                    verb,
                    counted,
                    result_formats,
                    omit_description,
                ))
                .await;
            }
            Err((code, message)) => {
                fail_statement(state, stream, &code, &message).await?;
                return Ok(());
            }
        }
    } else {
        stmt
    };
    // Again on what the function bodies and views became: one made before
    // the guard existed may read a catalogue. Then every read of
    // `rdb_roles` left is given its masked projection, last, so nothing
    // after this reads a verifier.
    if let Some((code, message)) = catalogue_guard(state, stmt) {
        return fail_statement(state, stream, code, &message).await;
    }
    let masked_roles;
    let stmt = if state.system_catalog || state.system_statement {
        stmt
    } else {
        match crate::core::rql::privileges::mask_role_catalog(stmt) {
            Some(text) => {
                crate::core::rql::prepared::note_rewritten();
                masked_roles = text;
                masked_roles.as_str()
            }
            None => stmt,
        }
    };
    // Row-level security (R3): the policies of the tables it names, as
    // predicates before the scan; new rows checked as they are stored, a
    // row at a time.
    let rls_text;
    let mut rls_check: Option<(String, String)> = None;
    let stmt = if role_scoped {
        let role = state.principal.name.clone();
        let actor = crate::core::rql::policies::Actor { role: &role, superuser: false };
        let substitute = |pred: &str| -> String {
            let probe = format!("SELECT {pred}");
            match session_rewrite(state, &probe, None, database) {
                Ok(Some(text)) => text.strip_prefix("SELECT ").map(str::to_string).unwrap_or(text),
                _ => pred.to_string(),
            }
        };
        let context = match crate::core::rql::policies::context(database, stmt, &actor, state.current_tx()).await {
            Ok(context) => context,
            Err((code, message)) => return fail_statement(state, stream, code, &message).await,
        };
        let applied = match &context {
            Some(context) => crate::core::rql::policies::rewrite(context, stmt, &actor, &substitute),
            None => Ok(crate::core::rql::policies::Applied { text: None, check: None }),
        };
        match applied {
            Ok(applied) => {
                rls_check = applied.check;
                match applied.text {
                    Some(text) => {
                        crate::core::rql::prepared::note_rewritten();
                        rls_text = text;
                        rls_text.as_str()
                    }
                    None => stmt,
                }
            }
            Err((code, message)) => return fail_statement(state, stream, code, &message).await,
        }
    } else {
        stmt
    };
    if let Some((table, check)) = rls_check {
        let event = if stmt.trim_start().get(..6).is_some_and(|h| h.eq_ignore_ascii_case("INSERT")) {
            crate::core::rql::triggers::Event::Insert
        } else {
            crate::core::rql::triggers::Event::Update
        };
        return trigger_exec::run_triggered_write_checked(database, state, stream, stmt, event, &table, result_formats, omit_description, Some(check))
            .await;
    }
    // A write to a table with triggers runs a row at a time
    // (`trigger_exec`).
    if let Some((event, table)) = trigger_exec::triggered_write(database, state, stmt).await {
        return trigger_exec::run_triggered_write(database, state, stream, stmt, event, &table, result_formats, omit_description)
            .await;
    }

    // A data-modifying CTE and the statement it feeds are one statement, so
    // they need one transaction. Outside an explicit block there is none yet —
    // `execute` would open its own *after* the CTE bodies had already run and
    // committed — so one is opened here to span both, and closed on the outcome.
    //
    // That transaction **is** the statement's owner O (§7 Owner, Q1), never a
    // second owner beside it: its CTE bodies and the outer statement hold
    // their locks as O. Should O already have been begun as a plain owner, a
    // transaction of its own acts for it through an alias instead.
    let mut _cte_alias: Option<crate::core::mvcc::row_locks::AliasGuard<'_>> = None;
    let cte_tx = match state.current_tx() {
        Some(tx) => Some((tx, false)),
        // A derived table read at the wire too: its rows and the write are
        // one transaction's, so the write is handed their snapshot.
        None if crate::core::rql::cte::has_with_clause(stmt)
            || crate::core::rql::statement_snapshot::is_write_read_at_the_wire(stmt) =>
        {
            let tx = match crate::core::mvcc::owner::adopt_transaction() {
                Some(o) => o,
                None => {
                    let tx = database.transactions.begin_autocommit();
                    _cte_alias = crate::core::mvcc::owner::ensure()
                        .map(|o| database.row_locks.owner_alias(tx, o.owner));
                    tx
                }
            };
            Some((tx, true))
        }
        None => None,
    };
    let effective_tx = cte_tx
        .map(|(tx, _)| tx)
        .unwrap_or(crate::core::mvcc::transaction::FROZEN_TX);
    let mut owned_tx = OwnedStatementTx {
        database,
        tx: cte_tx.and_then(|(tx, owned)| owned.then_some(tx)),
    };

    // A unique index is a constraint; rewritten into the ALTER TABLE the engine
    // enforces before anything else looks at the statement. It is still tagged
    // and refused in a read-only block as the CREATE INDEX the client sent.
    // A unique index on an expression (`rql::expression_key`): each
    // expression gets its hidden generated column first, added by this
    // session so that a block which rolls back takes it too, and the index
    // is then the ordinary key over those columns.
    let named_index = crate::core::rql::expression_key::named(stmt);
    let stmt = named_index.as_deref().unwrap_or(stmt);
    let expression_keyed;
    let stmt = match crate::core::rql::expression_key::plan(database, stmt) {
        Ok(None) => stmt,
        Ok(Some(plan)) => {
            for add in &plan.adds {
                if let Err(e) = Box::pin(view_statements::run_internal_ddl(database, state, add)).await? {
                    return fail_statement(state, stream, sqlstate_for(&e), &e).await;
                }
            }
            expression_keyed = plan.statement;
            expression_keyed.as_str()
        }
        // PostgreSQL's code for a volatile index expression; anything else
        // refused here is a kind of expression not indexed yet.
        Err(e) if e.starts_with("functions in index expression") => {
            return fail_statement(state, stream, "42P17", &e).await;
        }
        Err(e) => return fail_statement(state, stream, "0A000", &e).await,
    };
    let rewritten_unique;
    let (stmt, unique_index) = match crate::core::rql::lexer_alter::unique_index_as_constraint(stmt) {
        Some(altered) => {
            rewritten_unique = altered;
            (rewritten_unique.as_str(), true)
        }
        None => (stmt, false),
    };

    // A reshape or a conversion to a partitioned table moves every row into
    // new files and is engine-only: refused in a block (25001), as
    // PostgreSQL refuses its own commands that cannot roll back (2026-11-12).
    // Applied at once with the warning below before, it outlived a ROLLBACK.
    // It opens no implicit block (`opens_an_implicit_block`), so a
    // multi-statement string holding one runs statement by statement.
    if state.transaction.is_some()
        && let Some(verb) = crate::core::partition::reshape::restructure_verb(stmt)
    {
        fail_statement(state, stream, "25001", &format!("{verb} cannot run inside a transaction block")).await?;
        return Ok(());
    }

    // DDL `database::block_ddl` does not cover does not participate in
    // rollback here: what is left of it applied inside this block persists
    // even if the block later aborts. Every
    // PostgreSQL client assumes the opposite — a migration runner wraps its
    // statements in one transaction precisely to get all-or-nothing — so the
    // divergence is warned when it becomes possible, which is the only moment
    // it can be seen: by abort time the damage is already applied.
    if state.current_tx().is_some() {
        let head = stmt.trim_start().to_ascii_uppercase();
        // Not TRUNCATE: it deletes rows in the block's transaction, and
        // rolls back with it (`executor::execute_truncate`).
        // Nor a role statement, whose catalogue write is the block's
        // (`execute_role_statement_in`), nor CREATE/DROP DATABASE, which a
        // block refuses (25001).
        if (head.starts_with("CREATE") || head.starts_with("ALTER") || head.starts_with("DROP"))
            && !database.block_ddl_covers(stmt)
            && crate::auth::parse_role_statement(stmt).is_none()
            && parse_database_statement(stmt).is_none()
        {
            log::warn!(
                "DDL inside an explicit transaction cannot be rolled back by this engine; if this block aborts, its effects will persist: {}",
                stmt.chars().take(120).collect::<String>()
            );
            // To the client too, which is the one that can act on it: in the
            // log alone a migration runner never saw it.
            crate::core::notice::push(
                "WARNING",
                "01000",
                "this statement is applied at once and will not be undone if the transaction rolls back",
            );
        }
    }

    // A `LOCK TABLE` outside a transaction block would be released the instant
    // the statement ended, so the caller would be told it holds a lock it does
    // not. PostgreSQL refuses it, and the check belongs here because only the
    // session knows whether a block is open.
    if state.transaction.is_none()
        && stmt
            .trim_start()
            .get(..4)
            .is_some_and(|w| w.eq_ignore_ascii_case("LOCK"))
        && crate::core::rql::row_lock::parse_lock_table(stmt).is_some()
    {
        fail_statement(
            state,
            stream,
            "25P01",
            "LOCK TABLE can only be used in transaction blocks",
        )
        .await?;
        return Ok(());
    }

    // On a node that replicates, a write carries the values of its
    // non-deterministic calls (`now()`, `random()`, `gen_random_uuid()`):
    // the peers run the statement's text again (`rql::replicated_values`).
    let deterministic;
    let stmt = if database.replication.is_active() {
        match crate::core::rql::replicated_values::fold_write(stmt, &database).await {
            crate::core::rql::replicated_values::Fold::Unchanged => stmt,
            crate::core::rql::replicated_values::Fold::Rewritten(text) => {
                crate::core::rql::prepared::note_rewritten();
                deterministic = text;
                deterministic.as_str()
            }
            crate::core::rql::replicated_values::Fold::Refused(message) => {
                fail_statement(state, stream, "0A000", &message).await?;
                return Ok(());
            }
        }
    } else {
        stmt
    };

    // `WHERE created_at < NOW()` reaches the predicate tokenizer as the unknown
    // column `NOW`, so the constant parts are evaluated once here, before
    // anything parses the clause.
    // A constant PostgreSQL refuses to compute (`2147483647 + 1`) is refused
    // here, whatever column it meets.
    let folded_where = match crate::core::rql::executor::fold_where_constants_checked(stmt) {
        Ok(folded) => folded,
        Err(e) => {
            // The refusals are data exceptions: an overflowing integer
            // constant (22003), a literal its cast cannot read (22P02,
            // 22008, …). Each keeps its own code; one the classifier does
            // not place in class 22 is the overflow it was first written for.
            let code = match sqlstate_for(&e) {
                code if code.starts_with("22") => code,
                _ => "22003",
            };
            fail_statement(state, stream, code, &e).await?;
            return Ok(());
        }
    };
    // A fold evaluated something into the text (`CURRENT_DATE`, `now()`,
    // `1 + 1`). Its answer may not hold next time, so a parse made from it is
    // not one to keep.
    if folded_where != stmt {
        crate::core::rql::prepared::note_rewritten();
    }
    let stmt = folded_where.as_str();

    // A statement naming `pg_class` or `pg_type` gets them built now and
    // pointed at temporary tables. Before the CTE and derived-table passes,
    // whose bodies run first: a driver's catalogue query reads `pg_type` from
    // a derived table (Npgsql's, as it connects), which ran before the
    // relation existed ("Table not found"). Nothing is built for a statement
    // that names none, which is every ordinary one.
    let catalog = match crate::core::rql::catalog_views::materialize(
        stmt,
        database,
        effective_tx,
        Some(&state.catalog),
    )
    .await
    {
        Ok(c) => c,
        Err(e) => {
            fail_statement(state, stream, materialize_sqlstate_in(&e, stmt), &e).await?;
            return Ok(());
        }
    };
    let stmt = catalog.as_ref().map(|c| c.rewritten.as_str()).unwrap_or(stmt);

    // An outer column a subquery names bare, qualified by its relation
    // (`rql::outer_columns`), so the correlated passes below find it.
    let qualified_outer;
    let stmt = match crate::core::rql::outer_columns::qualify_in(database, stmt) {
        Some(text) => {
            crate::core::rql::prepared::note_rewritten();
            qualified_outer = text;
            qualified_outer.as_str()
        }
        None => stmt,
    };
    // A correlated scalar subquery (`(SELECT max(v) FROM u WHERE u.k =
    // t.k)`), as the `LATERAL` join it means (`rql::correlated`), before the
    // passes that materialise such joins.
    let correlated;
    let stmt = match crate::core::rql::correlated::rewrite_select(stmt) {
        Some(Ok(rewritten)) => {
            crate::core::rql::prepared::note_rewritten();
            correlated = rewritten;
            correlated.as_str()
        }
        Some(Err(e)) => {
            if let Some(c) = &catalog {
                crate::core::rql::cte::drop_temps(database, &c.temps, effective_tx).await;
            }
            let code = if e.contains("only one column") {
                "42601"
            } else if e.contains("uses ungrouped column") {
                "42803"
            } else {
                "0A000"
            };
            fail_statement(state, stream, code, &e).await?;
            return Ok(());
        }
        None => stmt,
    };


    // A statement with CTE bodies or derived tables runs parts of itself
    // before the engine sees its outer statement, so its whole known table
    // set is taken here, at once and in name order, before any part runs
    // (§7 Acquisition); the engine's entry then finds every lock held. A
    // plain statement's set is taken at the engine's entry.
    if crate::core::rql::cte::has_with_clause(stmt) || crate::core::rql::lock_set::names_a_subquery(stmt) {
        if let Err(e) = crate::core::rql::executor::lock_statement_set(database, stmt).await {
            if let Some(c) = &catalog {
                crate::core::rql::cte::drop_temps(database, &c.temps, effective_tx).await;
            }
            fail_statement(state, stream, sqlstate_in(&e, stmt), &e).await?;
            return Ok(());
        }
    }

    let materialized = match crate::core::rql::cte::materialize(stmt, database, effective_tx).await
    {
        Ok(m) => m,
        Err(e) => {
            if let Some(c) = &catalog {
                crate::core::rql::cte::drop_temps(database, &c.temps, effective_tx).await;
            }
            // 0A000 is `feature_not_supported`, which is what an unsupported
            // CTE shape is; a body that ran and failed keeps its own class.
            fail_statement(state, stream, materialize_sqlstate_in(&e, stmt), &e).await?;
            return Ok(());
        }
    };
    let after_cte = materialized
        .as_ref()
        .map(|m| m.rewritten.as_str())
        .unwrap_or(stmt);

    // A derived table — `FROM (SELECT …) alias` — becomes a temporary relation
    // the same way a CTE does, and for the same reason: the scan reads one
    // relation at a time. Run after the CTE rewrite so a derived table inside a
    // CTE body is handled too.
    let derived =
        match crate::core::rql::cte::materialize_derived(after_cte, database, effective_tx).await {
            Ok(d) => d,
            Err(e) => {
                if let Some(m) = &materialized {
                    crate::core::rql::cte::drop_temps(database, &m.temps, effective_tx).await;
                }
                if let Some(c) = &catalog {
                    crate::core::rql::cte::drop_temps(database, &c.temps, effective_tx).await;
                }
                fail_statement(state, stream, materialize_sqlstate_in(&e, stmt), &e).await?;
                return Ok(());
            }
        };
    let after_derived = derived
        .as_ref()
        .map(|d| d.rewritten.as_str())
        .unwrap_or(after_cte);

    let effective = after_derived;
    // Materialised relations are per execution, so a parse of the rewritten
    // text names relations the next execution will not have.
    if materialized.is_some() || derived.is_some() || catalog.is_some() {
        crate::core::rql::prepared::note_rewritten();
    }

    // The outer statement runs in the same transaction as its CTE bodies.
    let restore_tx = state.statement_tx;
    if let Some((tx, owned)) = cte_tx {
        if owned {
            state.statement_tx = Some(tx);
        }
    }
    // One parse memo per statement: its describe, its scales and its run
    // read the same SELECT (`lexer_query::parse_memo_scope`).
    let result = Box::pin(crate::core::rql::lexer_query::parse_memo_scope(execute_single_statement_inner(
        database,
        state,
        stream,
        effective,
        result_formats,
        omit_description,
        unique_index,
    )))
    .await;

    state.statement_tx = restore_tx;

    // The statement text is the one thing an error message usually cannot
    // reconstruct, and without it a client-side failure gives no way to tell
    // *which* statement the engine refused. Logged once, at the boundary where
    // the outcome is known.
    if state.statement_failed && !state.deferred_conflict {
        // Read rather than taken: `execute_recorded` needs the same message to
        // put in the statement log, and clears it before the next statement.
        match state.statement_error.as_deref() {
            // Redacted: a store statement that fails would otherwise write its
            // S3 keys to the server log, and a failing one is the likeliest to
            // be retried, logged again, and pasted into a bug report.
            Some(reason) => log::error!(
                "Statement failed ({}): {}",
                reason,
                crate::core::redact::for_log(effective)
            ),
            None => log::error!(
                "Statement failed: {}",
                crate::core::redact::for_log(effective)
            ),
        }
    }

    if let Some(c) = &catalog {
        crate::core::rql::cte::drop_temps(database, &c.temps, effective_tx).await;
    }
    if let Some(d) = &derived {
        crate::core::rql::cte::drop_temps(database, &d.temps, effective_tx).await;
    }
    if let Some(m) = &materialized {
        crate::core::rql::cte::drop_temps(database, &m.temps, effective_tx).await;
    }

    // Close the transaction opened above, if this call opened it. A statement
    // inside a `BEGIN` block owns neither the transaction nor the decision.
    //
    // The block poisons on failure, so `state.transaction.failed` is the record
    // of whether the statement worked — the same signal `COMMIT` reads.
    if let Some((tx, owned)) = cte_tx {
        if owned {
            owned_tx.disarm();
            let failed =
                state.statement_failed || state.transaction.as_ref().is_some_and(|t| t.failed);
            // Asked before the commit, which retires the transaction and
            // forgets the answer. A statement whose CTEs only read leaves
            // nothing on disk carrying this id, so it needs no outcome record —
            // and a data-modifying CTE reaches this as a writer, which is why
            // the question is asked of the write paths and not of the SQL.
            let wrote = database.transactions.wrote_family(tx);
            if failed {
                // Replayed whole (`run_statement`): the statement's owner O
                // goes on past this transaction, which may be O's own (an
                // adopted `WITH` transaction), so O is registered as
                // outliving it first. Left dead, O's table locks were pruned
                // under the replay, which then wrote under another session's
                // ACCESS EXCLUSIVE, and the wait-for graph lost its node.
                if state.deferred_conflict {
                    crate::core::mvcc::owner::outlive_adopted(tx);
                }
                database.abort_transaction(tx);
                if wrote {
                    flush_outcomes(database);
                }
            } else if !wrote {
                let family = database.commit_transaction(tx);
                if let Err(e) = database.publish_transaction(family).await {
                    return Err(io::Error::other(e));
                }
            } else {
                // Commit locally, make the outcome durable, and only then
                // publish — the ordering the replication path depends on, so a
                // peer never receives a transaction this node then disowns.
                //
                // The outcome record is logged without a sync of its own, and
                // the rows' sync covers it as well: they are records in one
                // log, appended rows-first, and replay stops at the first one
                // it cannot read whole.
                //
                // Rows on the other storage locations are synced before the
                // commit, so no session's root flush can carry the outcome to
                // disk ahead of them: `Database::commit_written_transaction`.
                let family = match database.commit_written_transaction(tx) {
                    Ok(family) => family,
                    Err(e) => {
                        log::error!("Could not make the written rows durable: {}", e);
                        database.abort_transaction(tx);
                        flush_outcomes(database);
                        return Err(io::Error::other(format!(
                            "could not commit: the rows written could not be made durable ({})",
                            e
                        )));
                    }
                };
                if let Err(e) = database.transactions.flush_deferred() {
                    log::error!("Could not record the transaction outcome: {}", e);
                    database.abort_transaction(tx);
                    return Err(io::Error::other(format!(
                        "could not commit: the transaction outcome could not be made durable ({})",
                        e
                    )));
                }
                if state.synchronous_commit() {
                    if let Err(e) = database.sync_own_location() {
                        log::error!("Could not make the written rows durable: {}", e);
                        database.abort_transaction(tx);
                        flush_outcomes(database);
                        return Err(io::Error::other(format!(
                            "could not commit: the rows written could not be made durable ({})",
                            e
                        )));
                    }
                }
                if let Err(e) = database.publish_transaction(family).await {
                    return Err(io::Error::other(e));
                }
            }
        }
    }
    result
}

async fn execute_single_statement_inner<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    stmt: &str,
    result_formats: &[i16],
    omit_description: bool,
    unique_index: bool,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // Every statement, not just the failing ones. A wrong *answer* is reported
    // as success, so when a client rejects what it was sent there is otherwise
    // nothing on this side naming the statement that produced it — which is the
    // position several days of debugging started from. Off at the default
    // level; `--log-level debug` turns it on.
    // The session and whether it is in a block: a pooled client's
    // statements interleave in the log, and which connection ran a DDL, in
    // or out of a block, decides whether a ROLLBACK can undo it.
    log::debug!(
        "Statement [pid {}{}]: {}",
        state.backend_pid,
        if state.transaction.is_some() { ", in block" } else { "" },
        crate::core::redact::for_log(stmt.trim())
    );

    if handle_transaction_control(database, state, stream, stmt).await? {
        return Ok(());
    }

    // Once a statement in a block has failed, PostgreSQL refuses the rest of
    // the block. Letting them through would produce a transaction that commits
    // having skipped the statement that did not work.
    if state.transaction.as_ref().is_some_and(|t| t.failed) {
        send_error_response(
            stream,
            "25P02",
            "current transaction is aborted, commands ignored until end of transaction block",
        )
        .await?;
        return Ok(());
    }

    // A cluster DDL is changing a table this touches (B4.6): retryable.
    #[cfg(feature = "sharding")]
    if !state.view_internal
        && let Some(e) = crate::core::shard::ddl::fenced_refusal(stmt)
    {
        fail_statement(state, stream, "40001", e.trim_start_matches("40001: ")).await?;
        return Ok(());
    }
    // On a follower of its shard's Raft group (B4.1): a write is refused,
    // and a read waits for the leader's read point, so it sees every write
    // committed before it began.
    #[cfg(feature = "sharding_raft")]
    if !state.view_internal
        && let Err(e) = crate::core::shard::raft_apply::statement_barrier(stmt).await
    {
        let (code, message) = e.split_once(": ").unwrap_or(("57P03", e.as_str()));
        let code: &'static str = if code == "25006" { "25006" } else { "57P03" };
        fail_statement(state, stream, code, message).await?;
        return Ok(());
    }
    // Ahead of every dispatch below, so a statement that administers the
    // server is refused before any handler — builtin, role, catalogue or
    // engine — sees it.
    if let Some(verb) = privileged_statement(stmt) {
        // A role changes its own password, and a CREATEROLE role manages
        // the roles that are not superusers (R2): let through to the role
        // handler, which runs them as anyone's.
        let delegated = !state.principal.may_administer()
            && matches!(verb, "CREATE ROLE" | "ALTER ROLE" | "DROP ROLE")
            && match crate::auth::parse_role_statement(stmt) {
                Some(Ok(statement)) => {
                    match crate::auth::role_statement_permitted(database, &state.principal.name, &statement, state.current_tx()).await {
                        Ok(()) => true,
                        Err(e) => {
                            fail_statement(state, stream, "42501", &e).await?;
                            return Ok(());
                        }
                    }
                }
                _ => false,
            }
            // CREATEDB (R2): the creator is copied into the new database as
            // RD1 says, as the role it is here, no superuser there either.
            || (!state.principal.may_administer()
                && verb == "CREATE DATABASE"
                && crate::auth::role_attrs(database, &state.principal.name, state.current_tx()).await.create_db)
            // A database's own owner (CREATEROLE, as a tenant's is) places
            // and moves its tables between the locations and stores the
            // operator gave it; adding or changing one stays the operator's.
            || (!state.principal.may_administer()
                && verb == "STORAGE PLACE"
                && (crate::auth::role_attrs(database, &state.principal.name, state.current_tx()).await.create_role
                    || privilege_statements::owns_placed_table(database, &state.principal.name, state.current_tx(), stmt).await));
        if !delegated && !state.principal.may_administer() {
            log::info!(
                "permission denied: {} attempted {} without superuser",
                state.principal.name,
                verb
            );
            fail_statement(
                state,
                stream,
                "42501",
                &format!("permission denied: {} requires superuser", verb),
            )
            .await?;
            return Ok(());
        }
        // A superuser of a customer database is not a process administrator
        // under strict tenant mode (licensed hook; open by default).
        let ctx = crate::core::policy_hooks::SessionContext {
            role: &state.principal.name,
            database: &database.name,
            protocol: "pgwire",
            superuser: state.principal.superuser,
        };
        if let Err(e) = crate::core::policy_hooks::check_privileged(&ctx, verb) {
            fail_statement(state, stream, "42501", e.trim_start_matches("42501: ")).await?;
            return Ok(());
        }
    }
    // Statements a licensed tenancy policy answers itself (CREATE TENANT,
    // SHOW TENANTS, …): rewritten into ordinary ones, run here in order.
    if crate::core::policy_hooks::installed() {
        let ctx = crate::core::policy_hooks::SessionContext {
            role: &state.principal.name,
            database: &database.name,
            protocol: "pgwire",
            superuser: state.principal.superuser,
        };
        match crate::core::policy_hooks::tenancy().rewrite_statement(&ctx, stmt) {
            None => {}
            Some(Err(e)) => {
                fail_statement(state, stream, "42501", e.trim_start_matches("42501: ")).await?;
                return Ok(());
            }
            Some(Ok(statements)) => {
                // The first failure ends the run, in a block or not: the
                // statements are steps of one (CREATE ROLE, CREATE DATABASE,
                // DROP ROLE), and a step after a failed one acts on the
                // wrong thing (a DROP ROLE of a role CREATE ROLE found
                // already there).
                let mut failed_at = None;
                for (i, s) in statements.iter().enumerate() {
                    Box::pin(execute_single_statement_unscoped(
                        database,
                        state,
                        stream,
                        s,
                        result_formats,
                        omit_description,
                    ))
                    .await?;
                    if state.statement_failed || state.transaction.as_ref().is_some_and(|t| t.failed) {
                        failed_at = Some(i);
                        break;
                    }
                }
                let (role, db) = (state.principal.name.clone(), database.name.clone());
                let ctx = crate::core::policy_hooks::SessionContext {
                    role: &role,
                    database: &db,
                    protocol: "pgwire",
                    superuser: state.principal.superuser,
                };
                let undo = crate::core::policy_hooks::tenancy().rewrite_finished(&ctx, stmt, failed_at);
                if !undo.is_empty() {
                    // The client has its failure: the undo's own outcome
                    // goes to the log, and the failure stays the statement's.
                    let kept = (state.statement_failed, state.statement_error.take(), state.error_in_batch);
                    for u in &undo {
                        match Box::pin(view_statements::run_internal(database, state, u)).await? {
                            Ok(_) => {}
                            Err(e) => log::warn!("undoing a failed tenant statement: {u}: {e}"),
                        }
                    }
                    (state.statement_failed, state.statement_error, state.error_in_batch) = kept;
                }
                return Ok(());
            }
        }
    }
    // Process-wide SHOWs are the operator's under strict tenant mode (T2, T4).
    if crate::core::policy_hooks::installed() {
        let ctx = crate::core::policy_hooks::SessionContext {
            role: &state.principal.name,
            database: &database.name,
            protocol: "pgwire",
            superuser: state.principal.superuser,
        };
        if let Err(e) = crate::core::policy_hooks::check_show(&ctx, stmt) {
            fail_statement(state, stream, "42501", e.trim_start_matches("42501: ")).await?;
            return Ok(());
        }
    }

    // `SELECT rdb_index_checkpoint('t')` (docs/persistent-indexes.md §3, a
    // clean point; B13): answered above the engine, with its row.
    if let Some(name) = parse_index_checkpoint(stmt) {
        return run_index_checkpoint(database, state, stream, name, omit_description).await;
    }

    // `SELECT rdb_index_check('t')` (docs/persistent-indexes.md §4 Audit;
    // B18): the audit's check on demand, answered above the engine.
    if let Some(name) = parse_index_check(stmt) {
        return Box::pin(run_index_check(database, state, stream, name, omit_description)).await;
    }

    // `SELECT rdb_verify_table('t')` / `SELECT rdb_verify_database()`
    // (core/verify.rs): every value read back, indexes and filter checked.
    if let Some(target) = parse_verify(stmt) {
        return Box::pin(run_verify(database, state, stream, target, omit_description)).await;
    }

    if handle_builtin_query(state, stream, stmt, omit_description).await? {
        return Ok(());
    }
    // Past the statements answered above the engine: the block's level is
    // fixed from here (`SessionTransaction::queried`).
    if let Some(t) = state.transaction.as_mut() {
        t.queried = true;
    }

    // A read-only block refuses what would write, as PostgreSQL does with
    // `25006`. The engine statements are checked once their purpose is known,
    // below; these are answered above the engine and so are checked here.
    let read_only = state
        .transaction
        .as_ref()
        .map(|t| t.read_only)
        .unwrap_or(state.default_read_only);
    if read_only {
        let verb = privileged_statement(stmt).filter(|v| {
            matches!(
                *v,
                "CREATE ROLE"
                    | "ALTER ROLE"
                    | "DROP ROLE"
                    | "CREATE DATABASE"
                    | "DROP DATABASE"
                    | "IMPORT DATABASE"
                    | "CREATE BRANCH"
                    | "DROP BRANCH"
                    | "RESET BRANCH"
                    | "PROMOTE BRANCH"
                    | "MERGE BRANCH"
            )
        });
        if let Some(verb) = verb {
            fail_statement(state, stream, "25006", &read_only_message(verb)).await?;
            return Ok(());
        }
    }

    // Role management is answered by the auth module: the catalogue is an
    // ordinary table, but `CREATE USER` has to become the right verifier rather
    // than storing the password as written.
    if let Some(parsed) = crate::auth::parse_role_statement(stmt) {
        match parsed {
            Err(e) => fail_statement(state, stream, "42601", &e).await?,
            Ok(statement) => {
                let tag = statement.tag();
                // In a block, the catalogue write is the block's: a
                // ROLLBACK takes the role back, as PostgreSQL's does.
                let tx = state.current_tx();
                let session_user = state.session_user.as_ref().map_or(&state.principal.name, |s| &s.name).clone();
                let kept = crate::auth::keep_session_user_on_first_role(database, &statement, &session_user, state.auth.method, tx).await;
                let done = match kept {
                    Ok(()) => crate::auth::execute_role_statement_in(database, statement, state.auth.method, tx).await,
                    Err(e) => Err(e),
                };
                match done
                {
                    Ok(()) => send_command_complete(stream, tag).await?,
                    Err(e) => fail_statement(state, stream, crate::auth::role_statement_sqlstate(&e), &e).await?,
                }
            }
        }
        return Ok(());
    }

    // `IMPORT DATABASE FROM POSTGRES … INTO …` creates a database, so like the
    // statements below it is answered here rather than by the executor, which
    // is handed one database and cannot see the catalogue.
    #[cfg(feature = "pg_import")]
    if crate::core::migrate::sql::is_import_statement(stmt) {
        return Box::pin(handle_import_statement(state, stream, stmt, omit_description)).await;
    }

    // `CREATE`/`DROP DATABASE` act on the catalogue rather than on the database
    // the session is attached to, so they are answered here rather than by the
    // executor, which only ever sees one database.
    if let Some(parsed) = parse_database_statement(stmt) {
        // PostgreSQL refuses both inside a transaction block (25001): a
        // database is not something a ROLLBACK can take back, here or there.
        // Run here, one was created or dropped and stayed through the
        // block's ROLLBACK. An implicit block never holds one: these
        // statements do not open it (`opens_an_implicit_block`).
        let verb = match &parsed {
            Ok(DatabaseStatement::Create { .. }) => Some("CREATE DATABASE"),
            Ok(DatabaseStatement::Drop { .. }) => Some("DROP DATABASE"),
            Ok(DatabaseStatement::AlterEncryption { .. }) => Some("ALTER DATABASE … ENCRYPTION"),
            Ok(DatabaseStatement::AlterRolePassword { .. }) => Some("ALTER DATABASE … ALTER ROLE"),
            // A branch is a database too; a merge commits on its own.
            #[cfg(feature = "db_branching")]
            Ok(DatabaseStatement::CreateBranch { .. }) => Some("CREATE BRANCH"),
            #[cfg(feature = "db_branching")]
            Ok(DatabaseStatement::DropBranch { .. }) => Some("DROP BRANCH"),
            #[cfg(feature = "db_branching")]
            Ok(DatabaseStatement::ResetBranch { .. }) => Some("RESET BRANCH"),
            #[cfg(feature = "db_branching")]
            Ok(DatabaseStatement::PromoteBranch { .. }) => Some("PROMOTE BRANCH"),
            #[cfg(feature = "db_branching")]
            Ok(DatabaseStatement::MergeBranch { .. }) => Some("MERGE BRANCH"),
            _ => None,
        };
        if let Some(verb) = verb
            && state.transaction.as_ref().is_some_and(|t| !t.implicit)
        {
            fail_statement(state, stream, "25001", &format!("{verb} cannot run inside a transaction block")).await?;
            return Ok(());
        }
        match parsed {
            Err(e) => fail_statement(state, stream, "42601", &e).await?,
            Ok(statement) => {
                Box::pin(handle_database_statement(state, stream, statement, omit_description)).await?
            }
        }
        return Ok(());
    }

    // An `IN (SELECT …)` is resolved into a literal list first. It has to
    // happen before the result metadata is derived, because that derivation
    // plans the statement and would reject the subquery it has not yet seen
    // flattened.
    //
    // Not inside a generation expression, which PostgreSQL refuses to hold a
    // subquery at all. Flattened here, `GENERATED ALWAYS AS (a + (SELECT
    // max(a) FROM t))` was created with whatever the maximum was that moment
    // baked in as a constant.
    //
    // Nor in an UPDATE or a DELETE, which the engine flattens itself, inside
    // each attempt: there its subqueries are read under the snapshot its rows
    // are scanned under (`statement_snapshot`). Flattened here, they were read
    // under one taken before the write's, and a writer committing between
    // the two made it write rows no single moment had match. The describe
    // below reads only the target and its `RETURNING`, which a subquery in
    // the predicate leaves as they are.
    let flattened;
    let write = stmt
        .trim_start()
        .as_bytes()
        .get(..6)
        .is_some_and(|w| w.eq_ignore_ascii_case(b"UPDATE") || w.eq_ignore_ascii_case(b"DELETE"));
    if write
        && (crate::core::rql::subquery::find_in_subquery(stmt).is_some()
            || crate::core::rql::subquery::find_exists(stmt).is_some()
            || crate::core::rql::subquery::find_scalar_subquery(stmt).is_some())
    {
        // The literals the engine folds in are this execution's answer.
        crate::core::rql::prepared::note_rewritten();
    }
    let stmt = if !write
        && (crate::core::rql::subquery::find_in_subquery(stmt).is_some()
            || crate::core::rql::subquery::find_exists(stmt).is_some()
            || crate::core::rql::subquery::find_scalar_subquery(stmt).is_some())
        && !crate::core::rql::generated::declares_generated(stmt)
    {
        match crate::core::rql::executor::substitute_in_subqueries(
            stmt,
            database,
            state
                .current_tx()
                .unwrap_or(crate::core::mvcc::transaction::FROZEN_TX),
        )
        .await
        {
            Ok(s) => {
                // The subquery's answer is now literal text in the statement.
                crate::core::rql::prepared::note_rewritten();
                flattened = s;
                flattened.as_str()
            }
            Err(e) => {
                // A subquery that ran and failed reports its own failure's code,
                // as it would have alone: a refusal inside `IN (…)` is still
                // 0A000. Only a subquery that could not be read is 42601.
                // A rewrite's own refusal ("a correlated EXISTS … is not
                // supported") is what its words say, 0A000; it was 42601.
                let code = match e.strip_prefix("subquery failed: ") {
                    Some(inner) => sqlstate_in(inner, stmt),
                    None => match sqlstate_in(&e, stmt) {
                        "XX000" => "42601",
                        code => code,
                    },
                };
                fail_statement(state, stream, code, &e).await?;
                return Ok(());
            }
        }
    } else {
        stmt
    };

    let purpose = match recognize_query_purpose(stmt) {
        Some(p) => p,
        None => {
            // `SELECT 1 + 1`, `SELECT now()`: a SELECT with no FROM, one row
            // evaluated with no columns (`rql::no_from`). After the builtins
            // above, which answer `version()` and the rest, and after the
            // scalar subqueries were replaced by their values.
            match crate::core::rql::no_from::parse(stmt) {
                Some(Ok(select)) => {
                    let rows = match select.wait().await.and_then(|()| select.rows()) {
                        Ok(rows) => rows,
                        Err(e) => {
                            let code = sqlstate_for(&e);
                            fail_statement(state, stream, code, &e).await?;
                            return Ok(());
                        }
                    };
                    let (columns, scales) = (select.columns(), select.scales());
                    let tag = format!("SELECT {}", rows.len());
                    // The rows as the engine made them, typed, for a
                    // native-protocol session (`native_session`).
                    if state.native_capture {
                        let mut answer = vec![2u8];
                        for row in &rows {
                            row.extend_serialized(&mut answer);
                        }
                        let described: Vec<(String, DbType)> = columns.iter().map(|(n, t)| (n.to_string(), t.clone())).collect();
                        state.native_result = Some(native_retag(answer, Some(&described), Some(&scales)));
                        return send_command_complete(stream, &tag).await;
                    }
                    return send_query_result(
                        stream,
                        Some(&columns),
                        Some(&scales),
                        &rows,
                        result_formats,
                        &tag,
                        omit_description,
                    )
                    .await;
                }
                Some(Err(e)) => {
                    let code = match sqlstate_for(&e) {
                        "XX000" => "42601",
                        code => code,
                    };
                    fail_statement(state, stream, code, &e).await?;
                    return Ok(());
                }
                None => {}
            }
            fail_statement(state, stream, "42601", "syntax error or unsupported query").await?;
            return Ok(());
        }
    };

    // A scalar subquery reading the outer row has a value per row, which
    // nothing evaluates for a SELECT: left in place its text reached the
    // select list or predicate parser, which called it a syntax error
    // (42601, "function '' is not supported yet") or an unknown column
    // (42703). It is valid SQL this engine does not implement: 0A000.
    if matches!(purpose, QueryPurpose::QueryRows(_))
        && crate::core::rql::subquery::may_nest_select(stmt)
        && crate::core::rql::subquery::find_correlated_scalar_subquery(stmt).is_some()
    {
        fail_statement(
            state,
            stream,
            "0A000",
            "a correlated scalar subquery (one that reads the outer row) is not supported; write it as a join",
        )
        .await?;
        return Ok(());
    }

    let purpose_kind = match &purpose {
        QueryPurpose::CreateTable(sql) if crate::core::rql::ctas::parse(sql).is_some() => PurposeKind::CreateTableAs,
        QueryPurpose::CreateTable(_) => PurposeKind::CreateTable,
        QueryPurpose::DropTable(_) => PurposeKind::DropTable,
        // PostgreSQL tags all three forms `ALTER TABLE`.
        QueryPurpose::AddColumn(_)
        | QueryPurpose::DropColumn(_)
        | QueryPurpose::RenameColumn(_) => PurposeKind::AlterTable,
        QueryPurpose::Vacuum(_) => PurposeKind::Vacuum,
        QueryPurpose::LockTable(_) => PurposeKind::LockTable,
        QueryPurpose::Truncate(_) => PurposeKind::Truncate,
        QueryPurpose::InsertRow(_) => PurposeKind::InsertRow,
        QueryPurpose::UpdateRow(_) => PurposeKind::UpdateRow,
        QueryPurpose::DeleteRow(_) => PurposeKind::DeleteRow,
        QueryPurpose::QueryRows(_) => PurposeKind::QueryRows,
        QueryPurpose::CreateIndex(_) => PurposeKind::CreateIndex,
        QueryPurpose::DropIndex(_) => PurposeKind::DropIndex,
        _ => PurposeKind::Other,
    };
    let purpose_kind = if unique_index { PurposeKind::CreateIndex } else { purpose_kind };

    // Below the write floor a statement that adds rows or objects is refused
    // before it writes any (`core::write_floor`); the commit refuses the
    // rest. DROP, TRUNCATE and DELETE are not refused here: they are how
    // space is given back.
    if matches!(
        purpose_kind,
        PurposeKind::InsertRow
            | PurposeKind::UpdateRow
            | PurposeKind::CreateTable
            | PurposeKind::CreateTableAs
            | PurposeKind::CreateIndex
            | PurposeKind::AlterTable
    ) && crate::core::write_floor::is_low()
    {
        let refusal = crate::core::write_floor::refusal();
        fail_statement(state, stream, "53100", refusal.trim_start_matches("53100: ")).await?;
        return Ok(());
    }

    if read_only {
        let verb = match purpose_kind {
            PurposeKind::CreateTable => Some("CREATE TABLE"),
            PurposeKind::CreateTableAs => Some("CREATE TABLE AS"),
            PurposeKind::DropTable => Some("DROP TABLE"),
            PurposeKind::AlterTable => Some("ALTER TABLE"),
            PurposeKind::CreateIndex => Some("CREATE INDEX"),
            PurposeKind::DropIndex => Some("DROP INDEX"),
            PurposeKind::InsertRow => Some("INSERT"),
            PurposeKind::UpdateRow => Some("UPDATE"),
            PurposeKind::DeleteRow => Some("DELETE"),
            PurposeKind::Truncate => Some("TRUNCATE TABLE"),
            _ => None,
        };
        if let Some(verb) = verb {
            fail_statement(state, stream, "25006", &read_only_message(verb)).await?;
            return Ok(());
        }
    }

    // Read before the description is computed, and again once the result
    // is built (finding L7): the description below reads the tables with no
    // lock, before the statement waits for its own, and a DDL that swaps a
    // table while it waits leaves it describing the old instance while the
    // rows come from the new one. A moved epoch recomputes it, under the
    // locks the statement then holds, from the instance the rows came from.
    let shape_epoch_before = database.shape_epoch();
    let (select_fields, select_scales) = match result_description(database, &purpose) {
        Ok(described) => described,
        Err((code, e)) => {
            fail_statement(state, stream, code, &e).await?;
            return Ok(());
        }
    };


    // `execute` consumes QueryPurpose, but we still want `purpose_kind`/`select_fields`.
    // Re-recognize the query to get an owned QueryPurpose to pass into the engine.
    //
    // A statement that does not re-recognise fails on its own rather than
    // closing the connection: an `Err` here would end the session, and the
    // client would see only its socket close.
    let Some(purpose_exec) = recognize_query_purpose(stmt) else {
        fail_statement(state, stream, "XX000", "internal error: the statement could not be re-read for execution").await?;
        return Ok(());
    };

    // A watched prepared write: what is handed over is what a later
    // execution hands over with its own values (`learned_write`).
    if let Some(capture) = state.write_capture.as_mut() {
        capture.hand_off(match &purpose_exec {
            QueryPurpose::UpdateRow(text) => Some((learned_write::Kind::Update, text.as_str())),
            QueryPurpose::DeleteRow(text) => Some((learned_write::Kind::Delete, text.as_str())),
            _ => None,
        });
    }

    // Inside a block the statement joins the session's transaction, so it sees
    // the block's own earlier writes and its effects stay invisible to everyone
    // else until COMMIT. Outside one, `execute` opens and closes a transaction
    // of its own.
    let resp = match state.current_tx() {
        // A `BROKER` statement runs as the session's role, which the
        // executor does not know (`privilege_statements::broker_statement`).
        #[cfg(feature = "broker")]
        _ if matches!(purpose_exec, QueryPurpose::Broker(_)) => {
            let QueryPurpose::Broker(sql) = &purpose_exec else { unreachable!() };
            privilege_statements::broker_statement(database, state, sql).await
        }
        Some(tx) => {
            crate::core::rql::executor::execute_in_txn(purpose_exec, database.clone(), tx).await
        }
        None => {
            crate::core::rql::executor::execute_with_sync(
                purpose_exec,
                database.clone(),
                state.synchronous_commit(),
            )
            .await
        }
    };
    // The result is built and the statement holds its locks: a table that
    // changed shape since the description was computed is described again,
    // from the instance the rows came from, so the rows and the description
    // they go out under (and that the shape check compares) agree.
    let (select_fields, select_scales) = if database.shape_epoch() != shape_epoch_before {
        match result_description(database, &purpose) {
            Ok(described) => described,
            Err((code, e)) => {
                fail_statement(state, stream, code, &e).await?;
                return Ok(());
            }
        }
    } else {
        (select_fields, select_scales)
    };
    crate::core::rql::prepared::note_description(&select_fields, &select_scales);
    send_engine_response(
        state,
        stream,
        stmt,
        resp,
        purpose_kind,
        select_fields.map(std::borrow::Cow::Owned),
        select_scales.as_deref(),
        result_formats,
        omit_description,
    )
    .await
}

/// The columns, and their declared scales, a statement's rows go out under:
/// the payload's description, which also types every cell (memory
/// `describe-and-payload-share-one-source`). Read from the tables' schemas
/// with no lock. `Err((sqlstate, message))` when the statement cannot be
/// described as it would run.
pub(crate) fn result_description(
    database: &Arc<Database>,
    purpose: &QueryPurpose,
) -> Result<(Option<Vec<(String, DbType)>>, Option<Vec<u32>>), (&'static str, String)> {
    // Precompute SELECT column metadata (needed even if result set is empty).
    // The declared decimal scale of each output column, where the statement
    // selects from a table that recorded one.
    let select_scales: Option<Vec<u32>> = match purpose {
        // Shared with the subquery boundary (`executor::query_output_scales`),
        // which must read the same bytes at the same scales.
        QueryPurpose::QueryRows(_) => crate::core::rql::executor::query_output_scales(purpose, database),
        // `RETURNING` sends rows too, and a returned column is read straight
        // from storage at its own scale. Without these arms every `RETURNING v`
        // over a `NUMERIC(p, s)` column was rendered at the engine default.
        other => purpose_returning_scales(database, other),
    };

    let select_fields = match purpose {
        // `SHOW REPLICATION` produces rows without a relation behind them, so
        // its one column is named here rather than derived from a schema.
        QueryPurpose::Replication(sql) => Some(
            crate::replication::sql::structured_fields(sql)
                .unwrap_or_else(crate::replication::sql::result_fields),
        ),
        QueryPurpose::Ledger(_) => Some(vec![("ledger".to_string(), DbType::STRING)]),
        // Likewise for the storage surface: its rows describe directories, not
        // a relation, so nothing can derive their names from a schema.
        #[cfg(feature = "storage_pools")]
        QueryPurpose::Storage(sql) => Some(
            crate::core::storage::sql::structured_fields(sql)
                .unwrap_or_else(crate::core::storage::sql::result_fields),
        ),
        // Introspection rows belong to no relation either, so their column
        // names come from the statement.
        QueryPurpose::Introspect(statement) => crate::core::introspect::result_fields(statement),
        // A `KV` command's rows belong to no relation; its columns come from
        // the command.
        #[cfg(feature = "kv_cache")]
        QueryPurpose::KvCache(sql) => Some(crate::core::kv_cache::sql::result_fields(sql)),
        #[cfg(feature = "broker")]
        QueryPurpose::Broker(sql) => Some(crate::core::broker::sql::result_fields(sql)),
        // A set operation whose first branch has no FROM: described by that
        // branch's constants (`no_from`), as `describe_query` describes it;
        // its columns are widened with the others below.
        QueryPurpose::QueryRows(qr) if from_less_first_branch(&qr.query).is_some() => {
            from_less_first_branch(&qr.query)
        }
        QueryPurpose::QueryRows(qr) if crate::core::rql::join::statement_has_join(&qr.query) => {
            let schema_of = |name: &str| database.schema_view(name).map(|t| t.schema().fields.clone());
            match crate::core::rql::join::plan_statement(&crate::core::rql::join::first_branch(&qr.query), &schema_of) {
                Ok(plan) => Some(join_output_columns(&plan, database)),
                // A comparison with no operator (`text = double precision`)
                // is PostgreSQL's 42883, not a syntax error.
                Err(e) if e.starts_with("operator does not exist") => return Err(("42883", e)),
                // An ambiguous name is 42702, as PostgreSQL's
                // `ambiguous_column`. Not every planner message through
                // `sqlstate_for`: a quoted name in it would choose the class.
                Err(e) if e.contains(" is ambiguous; qualify") => return Err(("42702", e)),
                // A refusal with a code of its own keeps it (a window frame's
                // 42P20, FILTER's 0A000); anything else is the statement's
                // syntax.
                // Read with the statement's own texts blanked
                // (`sqlstate_in`): a quoted name can hold an engine's words.
                Err(e) => return Err((match sqlstate_in(&e, &qr.query) { "XX000" => "42601", code => code }, e)),
            }
        }
        QueryPurpose::QueryRows(qr) => {
            // Copied out so the map guard — a shard read lock — is not held
            // across the `fail_statement` awaits below, which write to a socket
            // the client may have stopped draining. A pinned read guard blocks
            // any CREATE/DROP/ALTER for a name on that shard for as long as the
            // client stalls. (It does not block later readers: dashmap 6.1's
            // `try_lock_shared_fast` admits a reader unless a writer *holds* the
            // lock, so parked writers do not queue readers behind them.)
            let table = database.schema_view(&qr.table_name);
            let Some(table) = table else {
                return Err(("42P01", format!("relation \"{}\" does not exist", qr.table_name)));
            };
            // The type a select item is *advertised* as. Same rule as the
            // describe path: a shredded JSON column is stored as a `UUID` and
            // `reported_type` is what says `jsonb`. `result_type()` gives the
            // raw stored type for a plain column, so the two branches below
            // announced `uuid` whenever the select list also held a constant,
            // an expression, a window or an aggregate.
            //
            // These metadata feed the value formatter as well as the
            // `RowDescription`, so getting them wrong here did more than
            // mislabel: the formatter rendered the document *as a UUID* and
            // the client read the column as NULL. Storage was correct and the
            // document simply vanished on the wire.
            let advertised = |item: &crate::core::rql::aggregate::SelectItem| -> DbType {
                match item {
                    crate::core::rql::aggregate::SelectItem::Column { field, .. } => {
                        reported_type(field, table.schema())
                    }
                    other => other.reported_type(),
                }
            };
            // A `UNION` is described by its first branch, planned on its own:
            // a parenthesised one, `(SELECT … LIMIT 2) UNION …`, is not a
            // statement the select parser reads whole.
            // Always the first branch: read whole, the last branch's WHERE
            // was planned against the first branch's relation, and
            // `SELECT n FROM t2 EXCEPT SELECT a FROM t1 WHERE f` failed with
            // "column \"f\" does not exist".
            let first_branch = match crate::core::rql::join::split_union(&qr.query) {
                Some(Ok(parts)) => parts.branches.first().and_then(|b| recognize_query_purpose(b)),
                _ => None,
            };
            match row_fetch_from_select_query(first_branch.as_ref().unwrap_or(purpose), &table.schema().fields) {
                Ok(parsed)
                    if parsed.select_items.iter().any(|i| {
                        matches!(
                            i,
                            crate::core::rql::aggregate::SelectItem::Literal { .. }
                        | crate::core::rql::aggregate::SelectItem::Scalar { .. }
                        // A row expression fills an output slot no fetched
                        // column occupies, so the description has to come from
                        // the select list or the row goes out with more fields
                        // than were announced.
                        | crate::core::rql::aggregate::SelectItem::RowExpr { .. }
                        // A window fills an output slot no fetched column
                        // occupies, so its type must come from the select list.
                        | crate::core::rql::aggregate::SelectItem::Window { .. }
                        )
                    }) =>
                {
                    Some(
                        parsed
                            .select_items
                            .iter()
                            .map(|item| (item.label().to_string(), advertised(item)))
                            .collect::<Vec<_>>(),
                    )
                }
                Ok(parsed) if parsed.aggregate.is_some() => {
                    let plan = parsed.aggregate.as_ref().unwrap();
                    Some(
                        plan.items
                            .iter()
                            .map(|item| (item.label().to_string(), advertised(item)))
                            .collect::<Vec<_>>(),
                    )
                }
                // Describe's own list (`plain_select_fields`): the simple
                // query path labelled `SELECT id AS k` as `id` while Describe
                // said `k`, so a client reading by name found another column.
                Ok(parsed) => Some(plain_select_fields(&parsed, &table.schema().fields, |field| {
                    reported_type(field, table.schema())
                })),
                // A comparison with no operator (`text = double precision`)
                // is PostgreSQL's 42883, not a syntax error.
                Err(e) if e.starts_with("operator does not exist") => return Err(("42883", e)),
                // An ambiguous name is 42702, as PostgreSQL's
                // `ambiguous_column`. Not every planner message through
                // `sqlstate_for`: a quoted name in it would choose the class.
                Err(e) if e.contains(" is ambiguous; qualify") => return Err(("42702", e)),
                // A refusal with a code of its own keeps it (a window frame's
                // 42P20, FILTER's 0A000); anything else is the statement's
                // syntax.
                // Read with the statement's own texts blanked
                // (`sqlstate_in`): a quoted name can hold an engine's words.
                Err(e) => return Err((match sqlstate_in(&e, &qr.query) { "XX000" => "42601", code => code }, e)),
            }
        }
        QueryPurpose::UpdateRow(sql) | QueryPurpose::DeleteRow(sql) => {
            // The relation is the token after `UPDATE`, or after `DELETE FROM`.
            let skip = if matches!(purpose, QueryPurpose::UpdateRow(_)) {
                1
            } else {
                2
            };
            let name = sql
                .split_whitespace()
                .nth(skip)
                .unwrap_or("")
                .trim_matches('"')
                .to_string();
            // As above: the fields are copied out so no shard read lock is
            // live across the `fail_statement` await.
            let fields = database.schema_view(&name)
                .map(|t| (t.schema().fields.clone(), t.schema().json_columns.clone()));
            match fields {
                None => None,
                Some((fields, json_columns)) => {
                    // A list reading the FROM (USING) list's relations is
                    // described with each of those columns a NULL of its
                    // type (`executor::returning_described_over_join`).
                    let over_join = crate::core::rql::executor::returning_described_over_join(sql, database);
                    let sql = over_join.as_deref().unwrap_or(sql);
                    match crate::core::rql::lexer_ir::returning_columns(sql, &fields) {
                        Some(Ok(cols)) => Some(
                            cols.iter()
                                .map(|f| (f.name.clone(), reported_type_of(f, &json_columns)))
                                .collect::<Vec<_>>(),
                        ),
                        // An item reading the FROM (USING) list's relations
                        // names columns that exist: a construct this does not
                        // implement, 0A000, not the 42703 of a misspelled one.
                        Some(Err(e)) if returning_reads_joined_relation(sql, &e, &fields, database) => {
                            return Err((
                                "0A000",
                                format!(
                                    "{e}: RETURNING a column of a relation in the {} list is not supported; \
                                     return the target's own columns",
                                    if matches!(purpose, QueryPurpose::UpdateRow(_)) { "FROM" } else { "USING" }
                                ),
                            ))
                        }
                        Some(Err(e)) => return Err((returning_sqlstate(&e), e)),
                        None => None,
                    }
                }
            }
        }
        QueryPurpose::InsertRow(ir) => match database.schema_view(&ir.table_name)
            .map(|t| (t.schema().fields.clone(), t.schema().json_columns.clone()))
        {
            None => None,
            Some((fields, json_columns)) => {
                match crate::core::rql::lexer_ir::returning_columns(&ir.query, &fields) {
                    Some(Ok(cols)) => Some(
                        cols.iter()
                            .map(|f| (f.name.clone(), reported_type_of(f, &json_columns)))
                            .collect::<Vec<_>>(),
                    ),
                    Some(Err(e)) => return Err((returning_sqlstate(&e), e)),
                    None => None,
                }
            }
        },
        // `SHOW BACKUPS` and `RESTORE` return rows that belong to no table, so
        // their column names come from the statement rather than from a schema.
        #[cfg(feature = "s3_backup")]
        QueryPurpose::Backup(statement) => crate::core::rql::backup_exec::result_fields(statement),
        _ => None,
    };
    // A `UNION`'s fields come from its first branch; its integer columns are
    // widened here as `describe_query` widens them, so they match the rows.
    let select_fields = match purpose {
        QueryPurpose::QueryRows(qr) => {
            select_fields.map(|fields| match crate::core::rql::join::union_branches(&qr.query) {
                // The statement runs as it is here, its CTEs and derived
                // tables already materialised into real relations.
                Some(branches) => union_bpchar_fields(
                    &branches,
                    database,
                    widen_fields_by(
                        crate::core::rql::set_ops::widened_branch_integers(&branches, database, &[]),
                        fields,
                    ),
                ),
                None => fields,
            })
        }
        _ => select_fields,
    };

    Ok((select_fields, select_scales))
}

/// A native answer's rows (`2` and the serialized rows) with each cell
/// typed as its column is declared, not as it is stored: a `jsonb` document
/// as its JSON text (tag `JSON`), a `json` column's text as `JSONTEXT`, a
/// `bytea` as `BYTEA`, an array as `ARRAY`, a `timestamp` as `TIMESTAMP`,
/// and a sixteen-byte `NUMERIC` carrying its scale (`decimal_cell_with_scale`):
/// the column's, from `scales`, or the engine's own trimmed of trailing
/// zeros, as the PostgreSQL listener's text shows it. Each went out under its
/// storage type: a document as engine bytes a client refused, an array or a
/// `bytea` as text, a NUMERIC with no point.
pub(crate) fn native_retag(answer: Vec<u8>, fields: Option<&[(String, DbType)]>, scales: Option<&[u32]>) -> Vec<u8> {
    use crate::core::row::row::{serialized_cells, serialized_rows};
    #[cfg(feature = "enable_long_row")]
    const LEN_HEADER: usize = 8;
    #[cfg(not(feature = "enable_long_row"))]
    const LEN_HEADER: usize = 4;

    if answer.first() != Some(&2) {
        return answer;
    }
    let declared = |at: usize| fields.and_then(|f| f.get(at)).map(|(_, t)| t);
    // An answer nothing retypes is left as it is, not rewritten. Every row is
    // read for that, not the first alone (`any_cell`).
    let applies = |stored: &DbType, declared: Option<&DbType>| {
        matches!(
            (stored, declared),
            (DbType::DECIMAL, _)
                | (DbType::STRING | DbType::JSONB, Some(DbType::JSONB))
                | (DbType::STRING, Some(DbType::JSONTEXT | DbType::BYTEA | DbType::ARRAY | DbType::ARRAYOF(_) | DbType::VECTOR | DbType::HALFVEC | DbType::SPARSEVEC))
                | (DbType::DATETIME, Some(DbType::TIMESTAMP))
        )
    };
    let needed = match any_cell(&answer[1..], |at, stored| applies(stored, declared(at))) {
        Some(needed) => needed,
        None => return answer,
    };
    if !needed {
        return answer;
    }
    // Rewritten cell by cell from the answer's own bytes, straight into the
    // reply (`Row::extend_serialized`'s layout: a payload-length header,
    // then per cell its size, schema id, bytes and type tag). Decoding every
    // row into pooled cells and serializing them again cost more than the
    // retyping, on every answer with a NUMERIC or a document in it.
    fn cell(out: &mut Vec<u8>, schema_id: u32, data: &[u8], tag: &DbType) {
        out.extend_from_slice(&(data.len() as u64).to_le_bytes());
        out.extend_from_slice(&u64::from(schema_id).to_le_bytes());
        out.extend_from_slice(data);
        out.push(tag.to_byte());
    }
    let mut out = Vec::with_capacity(answer.len() + answer.len() / 4 + 16);
    out.push(2u8);
    let mut changed = false;
    let mut text = Vec::new();
    for row in serialized_rows(&answer[1..]) {
        let Ok(row) = row else {
            return answer;
        };
        let Ok(cells) = serialized_cells(row) else {
            return answer;
        };
        let start = out.len();
        out.extend_from_slice(&[0u8; LEN_HEADER]);
        for (at, c) in cells.enumerate() {
            let Ok(c) = c else {
                return answer;
            };
            match (&c.column_type, declared(at)) {
                (DbType::DECIMAL, _) if c.data.len() == 16 => {
                    let mut mantissa = i128::from_le_bytes(c.data.try_into().expect("sixteen bytes"));
                    let scale = match scales.and_then(|s| s.get(at)).copied() {
                        Some(scale) => scale,
                        None => {
                            let mut scale = crate::core::value_codec::DECIMAL_SCALE;
                            while scale > 0 && mantissa % 10 == 0 {
                                mantissa /= 10;
                                scale -= 1;
                            }
                            scale
                        }
                    };
                    let bytes = crate::core::value_codec::decimal_cell_with_scale(mantissa, scale);
                    cell(&mut out, c.schema_id, &bytes, &c.column_type);
                    changed = true;
                }
                (DbType::STRING | DbType::JSONB, Some(DbType::JSONB)) => {
                    text.clear();
                    if crate::core::jsonb::render_text_into(c.data, &mut text).is_ok() {
                        cell(&mut out, c.schema_id, &text, &DbType::JSON);
                        changed = true;
                    } else {
                        cell(&mut out, c.schema_id, c.data, &c.column_type);
                    }
                }
                (DbType::STRING, Some(DbType::JSONTEXT)) => {
                    cell(&mut out, c.schema_id, c.data, &DbType::JSONTEXT);
                    changed = true;
                }
                (DbType::STRING, Some(DbType::BYTEA)) => {
                    cell(&mut out, c.schema_id, c.data, &DbType::BYTEA);
                    changed = true;
                }
                (DbType::STRING, Some(DbType::ARRAY | DbType::ARRAYOF(_))) => {
                    cell(&mut out, c.schema_id, c.data, &DbType::ARRAY);
                    changed = true;
                }
                // A `vector` is stored as pgvector's binary form; it goes out
                // as the text pgvector prints (`[1,2.5,-3]`) under the text
                // tag, which every client already reads.
                (DbType::STRING, Some(DbType::VECTOR | DbType::HALFVEC | DbType::SPARSEVEC)) => match crate::core::vector::format_stored(c.data) {
                    Some(t) => {
                        cell(&mut out, c.schema_id, t.as_bytes(), &DbType::STRING);
                        changed = true;
                    }
                    None => cell(&mut out, c.schema_id, c.data, &c.column_type),
                },
                (DbType::DATETIME, Some(DbType::TIMESTAMP)) => {
                    cell(&mut out, c.schema_id, c.data, &DbType::TIMESTAMP);
                    changed = true;
                }
                _ => cell(&mut out, c.schema_id, c.data, &c.column_type),
            }
        }
        let payload = out.len() - start - LEN_HEADER;
        #[cfg(feature = "enable_long_row")]
        let header = (payload as u64).to_le_bytes();
        #[cfg(not(feature = "enable_long_row"))]
        let header = (payload as u32).to_le_bytes();
        out[start..start + LEN_HEADER].copy_from_slice(&header);
    }
    if !changed {
        return answer;
    }
    out
}

/// [`native_retag`] as it was written first: every row decoded into a `Row`,
/// retyped, and serialized again. The oracle its byte-level rewrite is
/// compared with.
#[cfg(test)]
fn native_retag_by_rows(answer: Vec<u8>, fields: Option<&[(String, DbType)]>, scales: Option<&[u32]>) -> Vec<u8> {
    if answer.first() != Some(&2) {
        return answer;
    }
    // Read from the first row: a column's cells share its type, and an
    // answer nothing retypes is left as it is, unparsed.
    let applies = |stored: &DbType, declared: Option<&DbType>| {
        matches!(
            (stored, declared),
            (DbType::DECIMAL, _)
                | (DbType::STRING | DbType::JSONB, Some(DbType::JSONB))
                | (DbType::STRING, Some(DbType::JSONTEXT | DbType::BYTEA | DbType::ARRAY | DbType::ARRAYOF(_) | DbType::VECTOR | DbType::HALFVEC | DbType::SPARSEVEC))
                | (DbType::DATETIME, Some(DbType::TIMESTAMP))
        )
    };
    let Ok(mut rows) = crate::core::row::row::vec_into_rows(&answer[1..]) else {
        return answer;
    };
    // Every row, as `native_retag` reads them (`any_cell`), decided here on
    // the decoded rows instead.
    if !rows.iter().any(|row| {
        row.columns
            .iter()
            .enumerate()
            .any(|(at, c)| applies(&c.column_type, fields.and_then(|f| f.get(at)).map(|(_, t)| t)))
    }) {
        return answer;
    }
    let mut changed = false;
    let block = |bytes: &[u8]| {
        let mut b = crate::memory_pool::MEMORY_POOL.acquire(bytes.len());
        b.into_slice_mut().copy_from_slice(bytes);
        b
    };
    for row in rows.iter_mut() {
        for (at, cell) in row.columns.iter_mut().enumerate() {
            let declared = fields.and_then(|f| f.get(at)).map(|(_, t)| t);
            match (&cell.column_type, declared) {
                (DbType::DECIMAL, _) if cell.data.into_slice().len() == 16 => {
                    let mut mantissa = i128::from_le_bytes(cell.data.into_slice().try_into().expect("sixteen bytes"));
                    let scale = match scales.and_then(|s| s.get(at)).copied() {
                        Some(scale) => scale,
                        None => {
                            let mut scale = crate::core::value_codec::DECIMAL_SCALE;
                            while scale > 0 && mantissa % 10 == 0 {
                                mantissa /= 10;
                                scale -= 1;
                            }
                            scale
                        }
                    };
                    cell.data = block(&crate::core::value_codec::decimal_cell_with_scale(mantissa, scale));
                    changed = true;
                }
                (DbType::STRING | DbType::JSONB, Some(DbType::JSONB)) => {
                    let mut text = Vec::new();
                    if crate::core::jsonb::render_text_into(cell.data.into_slice(), &mut text).is_ok() {
                        cell.data = block(&text);
                        cell.column_type = DbType::JSON;
                        changed = true;
                    }
                }
                (DbType::STRING, Some(DbType::JSONTEXT)) => {
                    cell.column_type = DbType::JSONTEXT;
                    changed = true;
                }
                (DbType::STRING, Some(DbType::BYTEA)) => {
                    cell.column_type = DbType::BYTEA;
                    changed = true;
                }
                (DbType::STRING, Some(DbType::ARRAY | DbType::ARRAYOF(_))) => {
                    cell.column_type = DbType::ARRAY;
                    changed = true;
                }
                (DbType::STRING, Some(DbType::VECTOR | DbType::HALFVEC | DbType::SPARSEVEC)) => {
                    if let Some(t) = crate::core::vector::format_stored(cell.data.into_slice()) {
                        cell.data = block(t.as_bytes());
                        changed = true;
                    }
                }
                (DbType::DATETIME, Some(DbType::TIMESTAMP)) => {
                    cell.column_type = DbType::TIMESTAMP;
                    changed = true;
                }
                _ => {}
            }
        }
    }
    if !changed {
        return answer;
    }
    let mut out = vec![2u8];
    for row in &rows {
        row.extend_serialized(&mut out);
    }
    out
}

/// Whether a native answer to `query` holds a cell [`native_retag`] may
/// retype, in any of its rows: a NUMERIC, a document or a
/// timestamp, or a text cell when a table `query` names declares a column
/// stored as text but typed otherwise (`jsonb`, `json`, `bytea`, an array).
/// The check that keeps a second parse of the statement and of its rows off
/// every other answer.
pub(crate) fn native_answer_needs_retag(answer: &[u8], database: &Database, query: &str) -> bool {
    match answer_retag(answer) {
        Retag::No => false,
        Retag::Yes => true,
        Retag::IfTextTyped => crate::core::rql::lock_set::relation_references(query)
            .iter()
            .any(|r| declares_text_typed(database, &r.name)),
    }
}

/// [`native_answer_needs_retag`] for an answer read from `table` alone, a
/// learned parse's: the table is known, so the statement is not read again
/// to find it.
pub(crate) fn native_answer_needs_retag_in(answer: &[u8], database: &Database, table: &str) -> bool {
    match answer_retag(answer) {
        Retag::No => false,
        Retag::Yes => true,
        Retag::IfTextTyped => declares_text_typed(database, table),
    }
}

/// [`native_answer_needs_retag_in`] for a caller that already knows whether
/// the table declares a text-typed column (`text_typed`), as of a shape
/// epoch it has checked.
pub(crate) fn native_answer_needs_retag_given(answer: &[u8], text_typed: bool) -> bool {
    match answer_retag(answer) {
        Retag::No => false,
        Retag::Yes => true,
        Retag::IfTextTyped => text_typed,
    }
}

/// Whether any cell of a native answer's rows (`rows`, the answer past its
/// kind byte) satisfies `wanted(column, stored type)`, or `None` when the
/// rows cannot be read.
///
/// Every row is read, stopping at the first cell that does. Reading the first
/// row alone assumed a column's cells share its type, and they do not: a
/// NULL is typed NULL, so an answer whose first row held a NULL where later
/// rows held a NUMERIC, a document, a `bytea` or a timestamp was judged to
/// need nothing, and those later rows went out under their storage types (a
/// document as engine bytes, a NUMERIC without its scale), while the same
/// rows in another order came out right. An expression's cells may also be
/// typed row by row (`CASE … THEN 1 ELSE 1.5 END`), so the first cell that
/// is not NULL does not speak for its column either. Walking the cell
/// headers costs little beside having made the rows, and a point query's
/// one row is read as before.
fn any_cell(rows: &[u8], mut wanted: impl FnMut(usize, &DbType) -> bool) -> Option<bool> {
    use crate::core::row::row::{serialized_cells, serialized_rows};
    for row in serialized_rows(rows) {
        for (at, cell) in serialized_cells(row.ok()?).ok()?.enumerate() {
            if wanted(at, &cell.ok()?.column_type) {
                return Some(true);
            }
        }
    }
    Some(false)
}

/// What a native answer's rows say about a retag.
enum Retag {
    No,
    Yes,
    /// A text cell: a retag only if a table declares a type stored as text.
    IfTextTyped,
}

/// Read from every row, not the first alone ([`any_cell`]).
fn answer_retag(answer: &[u8]) -> Retag {
    if answer.first() != Some(&2) {
        return Retag::No;
    }
    let mut text = false;
    // By type byte, off the cell headers: this runs over every row of every
    // native answer, and decoding each cell to ask its type was a tenth of a
    // thousand-row read.
    let (decimal, datetime, jsonb, string) =
        (DbType::DECIMAL.to_byte(), DbType::DATETIME.to_byte(), DbType::JSONB.to_byte(), DbType::STRING.to_byte());
    let found = crate::core::row::row::any_cell_type(&answer[1..], |stored| {
        if stored == decimal || stored == datetime || stored == jsonb {
            return true;
        }
        text |= stored == string;
        false
    });
    match found {
        // Unreadable rows are passed on as they are, as `native_retag` does.
        None => Retag::No,
        Some(true) => Retag::Yes,
        Some(false) if text => Retag::IfTextTyped,
        Some(false) => Retag::No,
    }
}

/// Whether `table` declares a column stored as text but typed otherwise.
fn declares_text_typed(database: &Database, table: &str) -> bool {
    database.schema_view(table).is_some_and(|t| {
        t.schema()
            .fields
            .iter()
            .any(|f| matches!(f.db_type, DbType::JSONB | DbType::JSONTEXT | DbType::BYTEA | DbType::ARRAY | DbType::ARRAYOF(_) | DbType::VECTOR | DbType::HALFVEC | DbType::SPARSEVEC))
    })
}

/// Turns the engine's answer to a statement into the wire messages that
/// answer the client.
#[allow(clippy::too_many_arguments)]
async fn send_engine_response<S>(
    state: &mut SessionState,
    stream: &mut S,
    stmt: &str,
    resp: Vec<u8>,
    purpose_kind: PurposeKind,
    select_fields: Option<std::borrow::Cow<'_, [(String, DbType)]>>,
    select_scales: Option<&[u32]>,
    result_formats: &[i16],
    omit_description: bool,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    if resp.is_empty() {
        fail_statement(state, stream, "XX000", "empty engine response").await?;
        return Ok(());
    }

    // A native-protocol session takes the engine's answer as it is
    // (`native_session`). A failure (3) still goes through
    // `fail_statement`, below, which is what fails the block.
    if state.native_capture && matches!(resp[0], 0..=2) {
        if resp[0] == 2 {
            let rows = match validate_serialized_rows(&resp[1..]) {
                Ok(n) => n,
                Err(e) => {
                    log::error!("the engine returned a damaged result: {}", e);
                    fail_statement(state, stream, "XX000", &format!("internal error: damaged result ({})", e)).await?;
                    return Ok(());
                }
            };
            #[cfg(feature = "query_stats")]
            crate::core::query_stats::note_rows(rows as u64);
            state.native_result = Some(native_retag(resp, select_fields.as_deref(), select_scales));
            return send_command_complete(stream, &format!("SELECT {}", rows)).await;
        }
        state.native_result = Some(resp.clone());
    }

    match resp[0] {
        0 => {
            // OK. Some engine paths also append an 8-byte LE rows-affected count after the tag.
            let rows_affected = if resp.len() >= 9 {
                let mut arr = [0u8; 8];
                arr.copy_from_slice(&resp[1..9]);
                Some(u64::from_le_bytes(arr))
            } else {
                None
            };

            // What a write reported as affected counts as this statement's
            // rows, which is what `pg_stat_statements.rows` means too.
            #[cfg(feature = "query_stats")]
            crate::core::query_stats::note_rows(rows_affected.unwrap_or(0));

            let tag = command_tag(purpose_kind, rows_affected);

            send_command_complete(stream, &tag).await?;
        }
        1 => {
            if resp.len() < 9 {
                fail_statement(state, stream, "XX000", "invalid rows-affected response").await?;
                return Ok(());
            }
            let mut arr = [0u8; 8];
            arr.copy_from_slice(&resp[1..9]);
            let rows = u64::from_le_bytes(arr);
            #[cfg(feature = "query_stats")]
            crate::core::query_stats::note_rows(rows);
            let tag = match purpose_kind {
                PurposeKind::DeleteRow => format!("DELETE {}", rows),
                PurposeKind::InsertRow => format!("INSERT 0 {}", rows),
                PurposeKind::UpdateRow => format!("UPDATE {}", rows),
                _ => format!("UPDATE {}", rows),
            };
            send_command_complete(stream, &tag).await?;
        }
        2 => {
            let rows_bytes = &resp[1..];
            // Checked whole before anything is sent; the rows are then encoded
            // from these bytes in place rather than decoded into `Row`s.
            // A damaged result fails the statement, not the session.
            let row_count = match validate_serialized_rows(rows_bytes) {
                Ok(n) => n,
                Err(e) => {
                    log::error!("the engine returned a damaged result: {}", e);
                    fail_statement(state, stream, "XX000", &format!("internal error: damaged result ({})", e)).await?;
                    return Ok(());
                }
            };
            // `INSERT ... RETURNING` sends rows but must still complete with an
            // INSERT tag; a client that saw "SELECT n" would not count the write.
            let tag = match purpose_kind {
                PurposeKind::InsertRow => format!("INSERT 0 {}", row_count),
                PurposeKind::UpdateRow => format!("UPDATE {}", row_count),
                PurposeKind::DeleteRow => format!("DELETE {}", row_count),
                _ => format!("SELECT {}", row_count),
            };
            // Decided now that the result is built (finding L7): see
            // `reconcile_shape`. The description it compares, and sends, is
            // the one the rows are encoded under.
            let built = match result_columns(select_fields, rows_bytes) {
                Ok(columns) => columns,
                Err(e) => {
                    fail_statement(state, stream, "XX000", &format!("internal error: damaged result ({})", e)).await?;
                    return Ok(());
                }
            };
            let omit = match reconcile_shape(state, omit_description, &built, purpose_kind).await? {
                ShapeReply::Omit => true,
                ShapeReply::Describe => false,
                ShapeReply::Refuse => {
                    fail_statement(state, stream, "0A000", CACHED_PLAN_CHANGED).await?;
                    return Ok(());
                }
            };
            if let Err(e) = send_serialized_query_result(
                stream,
                Some(&built),
                select_scales,
                rows_bytes,
                result_formats,
                &tag,
                omit,
            )
            .await
            {
                // A damaged stored value fails the statement, after the rows
                // sent before it, as PostgreSQL fails one mid-result.
                match CellDecodeError::of(&e) {
                    Some(bad) => {
                        let message = bad.to_string();
                        fail_statement(state, stream, "XX001", &message).await?;
                    }
                    None => return Err(e),
                }
            }
        }
        3 => {
            let msg = String::from_utf8_lossy(&resp[1..]).to_string();
            let code = sqlstate_in(&msg, stmt);
            // A conflict the caller will replay the whole statement for:
            // reported by nothing, but failed, so the transaction it opened
            // is aborted (`run_statement`).
            if state.defer_conflict && code == "40001" && state.transaction.is_none() {
                state.deferred_conflict = true;
                state.statement_failed = true;
                state.statement_error = Some(msg);
                return Ok(());
            }
            // A failure inside a block poisons it: every later statement is
            // refused until COMMIT or ROLLBACK closes it. Carrying on would
            // let the block commit with a hole in it.
            fail_statement(state, stream, code, &msg).await?;
        }
        _ => {
            fail_statement(state, stream, "XX000", "unknown engine response tag").await?;
        }
    }

    Ok(())
}

fn read_only_message(verb: &str) -> String {
    format!("cannot execute {} in a read-only transaction", verb)
}

/// The SQLSTATE an engine error is reported under.
///
/// The engine returns its failures as text, and every one used to reach the
/// client as `XX000 internal_error`. Drivers do not read the text: sqlx's
/// `is_unique_violation`, sea-orm's conflict handling, Hibernate's
/// `ConstraintViolationException` and every retry-on-`40001` loop branch on
/// the five-character code, so a unique violation under `XX000` is one an
/// application cannot tell from a crash. Classified here, at the one place the
/// engine's answer is turned into a wire message, by the phrases the engine
/// uses — which are PostgreSQL's own where the condition has one.
/// `message` with every quoted span (`"…"`, and `'…'` opened after a
/// non-word character, so an apostrophe in a word opens nothing) replaced
/// by a space. A quote that is never closed leaves the rest as it is.
fn unquoted(message: &str) -> String {
    let chars: Vec<char> = message.chars().collect();
    let mut out = String::with_capacity(message.len());
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        let opens = c == '"' || (c == '\'' && (i == 0 || !chars[i - 1].is_alphanumeric()));
        if opens {
            // The closing quote: the same character, not doubled, and for
            // `'` not followed by a word character (an apostrophe inside).
            let mut j = i + 1;
            let mut close = None;
            while j < chars.len() {
                if chars[j] == c {
                    if chars.get(j + 1) == Some(&c) {
                        j += 2;
                        continue;
                    }
                    if c == '"' || !chars.get(j + 1).is_some_and(|n| n.is_alphanumeric()) {
                        close = Some(j);
                        break;
                    }
                }
                j += 1;
            }
            if let Some(end) = close {
                out.push(' ');
                i = end + 1;
                continue;
            }
        }
        out.push(c);
        i += 1;
    }
    out
}

/// The SQLSTATE of a statement whose CTEs or derived tables could not be
/// built: `feature_not_supported` for a shape that is not, and the body's
/// own class when it ran and failed. A data-modifying CTE that met a
/// duplicate key reached the client as 0A000 ("the WITH clause 'w' failed:
/// duplicate value …"), and a client branching on 23505 never saw one.
/// Integrity (23), data (22), transaction rollback (40), cancellation (57),
/// lock (55) and resource (53, 58) classes pass through.
/// [`sqlstate_for`] of a failure of `statement`, with every text the client
/// wrote there that holds a quote character blanked from the message first.
///
/// `sqlstate_for` reads only unquoted text, which is sound while each quoted
/// span in the message is one the message made. A string or a quoted
/// identifier holding a quote of its own breaks that pairing wherever it is
/// echoed unescaped, and a few hundred messages echo a name or a fragment
/// as written: `UPDATE t SET "x' deadlock detected 'y" = 1` answered 40P01
/// ("column 'x' deadlock detected 'y' does not exist"). Blanking the
/// client's own quote-holding texts closes that for every message at once;
/// none of the engine's own words can be one, since none holds a quote.
///
/// Blanking can also take the engine's own words with it, where a client
/// text happens to repeat them: a real duplicate inserting the value
/// `'unique column "n"'` lost "UNIQUE column "n"" from "duplicate value for
/// UNIQUE column "n"" and answered XX000, not 23505. When blanking leaves
/// nothing recognisable, an integrity violation's own phrase stands — but
/// only an occurrence that is not wholly inside a text the statement wrote:
/// a message echoing the client's text unescaped (`Column '…' not found`)
/// must not let that text pick 23505 either.
pub(crate) fn sqlstate_in(message: &str, statement: &str) -> &'static str {
    let blanked = sqlstate_for(&blank_client_texts(message, statement));
    if blanked != "XX000" {
        return blanked;
    }
    engine_integrity_phrase(message, statement).unwrap_or(blanked)
}

/// The integrity class of `message` by a phrase of the engine's own that
/// [`blank_client_texts`] took out with a client text overlapping it: an
/// occurrence of the phrase reaching outside every place the message
/// repeats a text of `statement`, or opening the message — an engine
/// message that echoes a client's text puts its own words first
/// (`Column '…'`, `invalid input syntax …: "…"`), so a value spelling the
/// whole phrase (`'duplicate value for UNIQUE column "n"'`) cannot take it.
fn engine_integrity_phrase(message: &str, statement: &str) -> Option<&'static str> {
    const PHRASES: &[(&str, &str)] = &[
        ("duplicate value for unique", "23505"),
        ("duplicate key value", "23505"),
        ("violates foreign key constraint", "23503"),
        ("violates not-null constraint", "23502"),
        ("violates check constraint", "23514"),
    ];
    let lower = message.to_lowercase();
    let spans: Vec<(usize, usize)> = client_forms(statement)
        .iter()
        .filter(|f| !f.is_empty())
        .flat_map(|f| lower.match_indices(f.as_str()).map(|(at, m)| (at, at + m.len())).collect::<Vec<_>>())
        .collect();
    PHRASES.iter().find_map(|(phrase, code)| {
        lower
            .match_indices(phrase)
            .any(|(at, _)| at == 0 || !spans.iter().any(|&(start, end)| start <= at && at + phrase.len() <= end))
            .then_some(*code)
    })
}

/// The code a failed CTE body or derived table is reported under
/// ([`materialize_class`]), with [`sqlstate_in`]'s blanking.
pub(crate) fn materialize_sqlstate_in(message: &str, statement: &str) -> &'static str {
    // A body with a syntax error is one (`WITH c AS (SELECT … FROM t WHER
    // id = 1)`), not a feature this lacks.
    if message.contains("syntax error at or near") {
        return "42601";
    }
    materialize_class(sqlstate_in(message, statement))
}

/// `message` lowercased, with each string literal and quoted identifier of
/// `statement` that holds a `'` or `"` replaced by spaces, in every form a
/// message carries it: as written, unescaped, and re-escaped with either
/// quote doubled (`sql_literal`, `value_codec::double_quoted`).
fn blank_client_texts(message: &str, statement: &str) -> String {
    let mut out = message.to_lowercase();
    let forms = client_forms(statement);
    for form in forms.iter().filter(|f| !f.is_empty()) {
        if out.contains(form.as_str()) {
            out = out.replace(form.as_str(), &" ".repeat(form.len()));
        }
    }
    out
}

/// Every form a message may repeat a quote-holding text of `statement` in,
/// lowercased, longest first ([`blank_client_texts`]).
fn client_forms(statement: &str) -> Vec<String> {
    let mut forms: Vec<String> = Vec::new();
    for (written, text) in quoted_client_texts(statement) {
        let text = text.to_lowercase();
        forms.push(written.to_lowercase());
        forms.push(text.replace('\'', "''"));
        forms.push(text.replace('"', "\"\""));
        forms.push(text);
    }
    // Longest first: a shorter form is often inside a longer one.
    forms.sort_by_key(|f| std::cmp::Reverse(f.len()));
    forms.dedup();
    forms
}

/// Each `'…'` string and `"…"` identifier in `statement` that holds a quote
/// character once unescaped, as (written between its quotes, unescaped).
/// Escape and dollar-quoted strings are read as the standard strings they
/// mean first, as the engine reads them.
fn quoted_client_texts(statement: &str) -> Vec<(String, String)> {
    if !statement.contains('\'') && !statement.contains('"') {
        return Vec::new();
    }
    let normalized = crate::core::sql_scan::normalize_string_literals(statement)
        .map(|t| t.into_owned())
        .unwrap_or_else(|_| statement.to_string());
    let chars: Vec<char> = normalized.chars().collect();
    let mut found = Vec::new();
    let mut i = 0;
    while i < chars.len() {
        let quote = chars[i];
        if quote != '\'' && quote != '"' {
            i += 1;
            continue;
        }
        let mut j = i + 1;
        let mut written = String::new();
        let mut text = String::new();
        while j < chars.len() {
            if chars[j] == quote {
                if chars.get(j + 1) == Some(&quote) {
                    written.push(quote);
                    written.push(quote);
                    text.push(quote);
                    j += 2;
                    continue;
                }
                break;
            }
            written.push(chars[j]);
            text.push(chars[j]);
            j += 1;
        }
        if text.contains(['\'', '"']) {
            found.push((written, text));
        }
        i = j + 1;
    }
    found
}

/// The code a failed CTE body or derived table is reported under, given the
/// code of its own failure.
fn materialize_class(code: &'static str) -> &'static str {
    // A body naming a relation or column that is not there, or a column two
    // relations have, is the client's mistake, as it is outside a CTE
    // (42P01, 42703, 42702), not a missing feature.
    // `21`: a scalar subquery inside it that gave more than one row (a
    // correlated one runs as a derived relation), the data's, not a feature.
    // 42803: a grouped query reading an ungrouped column, in a subquery too.
    // 42804: a set operation in it over two type families.
    if ["21", "23", "22", "40", "57", "55", "53", "58", "42P01", "42703", "42702", "42803", "42804"]
        .iter()
        .any(|class| code.starts_with(class))
    {
        code
    } else {
        "0A000"
    }
}

/// The SQLSTATE of a `RETURNING` list that does not resolve: a column it
/// names that is not there (42703), or a qualifier naming no relation of the
/// statement (42P01), which this read as the column's error.
/// Whether the `RETURNING` item `message` reports unresolved against the
/// target's columns reads a relation of the statement's `FROM` list (an
/// `UPDATE`) or `USING` list (a `DELETE`): it names one of those relations
/// or their aliases as a qualifier, or a column one of them has and the
/// target does not. `UPDATE t SET … FROM s … RETURNING t.v / s.z` was
/// 42703, an undefined column, for columns that exist.
fn returning_reads_joined_relation(
    sql: &str,
    message: &str,
    target: &[crate::core::row::schema::SchemaField],
    database: &Database,
) -> bool {
    use crate::core::rql::join::find_keyword;
    let Some(item) = message.strip_prefix("RETURNING column '").and_then(|r| r.strip_suffix("' not found in schema"))
    else {
        return false;
    };
    let update = sql.trim_start().get(..6).is_some_and(|w| w.eq_ignore_ascii_case("UPDATE"));
    let keyword = if update { "FROM" } else { "USING" };
    let Some(at) = find_keyword(sql, keyword, 0) else { return false };
    let start = at + keyword.len();
    let end = ["WHERE", "RETURNING"].iter().filter_map(|k| find_keyword(sql, k, start)).min().unwrap_or(sql.len());
    // Each relation of the list: its name and alias as qualifiers, and its
    // columns. A relation starts the list, follows a comma or follows JOIN.
    // Each qualifier (a relation's name and its alias) with its relation's
    // columns, and every relation's columns together.
    let mut qualifiers: Vec<(String, Vec<String>)> = Vec::new();
    let mut columns: Vec<String> = Vec::new();
    let spaced = sql[start..end].replace(',', " , ");
    let tokens: Vec<&str> = spaced.split_whitespace().collect();
    let keyword_word = |t: &str| {
        ["ON", "AS", "JOIN", "INNER", "LEFT", "RIGHT", "FULL", "OUTER", "CROSS", "USING", ","]
            .iter()
            .any(|k| t.eq_ignore_ascii_case(k))
    };
    let mut expect_relation = true;
    let mut i = 0;
    while i < tokens.len() {
        let t = tokens[i];
        if expect_relation && !keyword_word(t) {
            let name = t.trim_matches('"');
            let own: Vec<String> = database
                .schema_view(name)
                .map(|view| view.schema().fields.iter().filter(|f| !f.is_deleted).map(|f| f.name.to_ascii_lowercase()).collect())
                .unwrap_or_default();
            columns.extend(own.iter().cloned());
            qualifiers.push((name.to_ascii_lowercase(), own.clone()));
            let mut j = i + 1;
            if tokens.get(j).is_some_and(|w| w.eq_ignore_ascii_case("AS")) {
                j += 1;
            }
            if let Some(alias) = tokens.get(j).filter(|w| !keyword_word(w)) {
                qualifiers.push((alias.trim_matches('"').to_ascii_lowercase(), own));
            }
            expect_relation = false;
        } else if t == "," || t.eq_ignore_ascii_case("JOIN") {
            expect_relation = true;
        }
        i += 1;
    }
    // The item's names: `q.c` or `c`, outside quoted text.
    let mut names: Vec<String> = Vec::new();
    let mut current = String::new();
    let mut quoted = false;
    for c in item.chars().chain(std::iter::once(' ')) {
        if c == '\'' {
            quoted = !quoted;
            current.clear();
            continue;
        }
        if !quoted && (c.is_ascii_alphanumeric() || c == '_' || c == '.' || c == '"') {
            current.push(c);
        } else {
            if !current.is_empty() && !current.starts_with(|d: char| d.is_ascii_digit() || d == '.') {
                names.push(current.replace('"', "").to_ascii_lowercase());
            }
            current.clear();
        }
    }
    names.iter().any(|name| match name.split_once('.') {
        // A column the named relation has: `s.nosuch` is still 42703.
        Some((q, c)) => qualifiers.iter().any(|(x, cols)| x == q && cols.iter().any(|k| k == c)),
        None => columns.iter().any(|c| c == name) && !target.iter().any(|f| f.name.eq_ignore_ascii_case(name)),
    })
}

fn returning_sqlstate(message: &str) -> &'static str {
    if message.starts_with("missing FROM-clause entry for table") {
        "42P01"
    } else {
        "42703"
    }
}

/// [`crate::core::rql::executor::insert_arity_refusal`] for a statement
/// being prepared, its target looked up by name; `None` when it is not an
/// `INSERT` or its table is unknown (the execute reports that).
fn insert_arity_refusal_of(database: &Database, sql: &str) -> Option<&'static str> {
    let Some(QueryPurpose::InsertRow(data)) = recognize_query_purpose(sql) else {
        return None;
    };
    let view = database.schema_view(&data.table_name)?;
    crate::core::rql::executor::insert_arity_refusal(view.schema(), sql)
}

pub(crate) fn sqlstate_for(message: &str) -> &'static str {
    let raw = message.to_ascii_lowercase();
    // Matched outside quoted text: a message quotes the value or statement
    // it is about, and that text is the client's. `'deadlock detected'`
    // written to an integer column read as 40P01, and a CTE quoting
    // `'could not serialize access'::int` as 40001, so a retry loop resent a
    // statement that fails the same way every time.
    let m = unquoted(&raw);
    let has = |needle: &str| m.contains(needle);
    let has_raw = |needle: &str| raw.contains(needle);

    // A write refused at commit because its transaction id could not be
    // reserved (`TransactionManager::check_ids_reserved`). Decided first: the
    // message quotes an operating-system error, whose words could steer the
    // branches below. `disk_full` when the disk is, `io_error` otherwise.
    // `cardinality_violation`: a scalar subquery (a correlated one run as a
    // `LATERAL` join included) that gave more than one row.
    // Sharding's refusals lead with their code (`core::shard`): a range this
    // shard does not own, a stale map, a fenced move, a statement that
    // names no route key in cluster mode. Matched on the message's own
    // prefix, never inside quoted text.
    // Ledger tables and vaults (`ledger_hooks`) lead with theirs too: a
    // retention lock or hold (55000), a policy that does not verify (XX001),
    // a clause that does not parse (42601).
    // Without regard to case: `sqlstate_in` hands this its message
    // lowercased (`blank_client_texts`), and a code with a letter in it
    // (`0A000`, `XX001`, `RDB02`) matched nothing then, so every encrypted
    // column refusal, tampered chain and stale shard map reached the client
    // as XX000. The vaults' own codes are here too (an unknown key 42704, an
    // existing one 42710, a bad argument 22023, …), which matched no phrase.
    for code in [
        "RDB02", "RDB03", "57P03", "0A000", "22003", "42501", "XX000", "55000", "XX001", "42601", "42704", "42P01",
        "42710", "22023", "22021", "42809", "42602", "58030", "22007", "22001", "25001", "08007", "25006",
        "53100", "3D000",
    ] {
        if message.get(..code.len()).is_some_and(|head| head.eq_ignore_ascii_case(code))
            && message[code.len()..].starts_with(':')
        {
            return code;
        }
    }
    // A `LANGUAGE javascript` function that threw or answered what its
    // return type is not (`core::js`): external_routine_exception, whether
    // it ran as a call, a procedure or a trigger. The internal call written
    // by hand is no function a client may call.
    if has("__rdb_js is internal") {
        return "42883";
    }
    if m.starts_with("javascript function ") || has(": javascript function ") {
        return "38000";
    }
    // Strict replication's refusal and shortfall, wrapped by a commit's
    // "could not commit: …".
    if has("25006: this node refuses writes") {
        return "25006";
    }
    // The write floor (`core::write_floor`), wrapped the same way.
    if has("53100: this node refuses writes") {
        return "53100";
    }
    if has("08007: transaction ") {
        return "08007";
    }
    // Wrapped by a caller that names the table or partition first.
    if has("rdb02: ") {
        return "RDB02";
    }
    if has("rdb03: ") {
        return "RDB03";
    }
    // `pg_sleep` evaluated over rows (`pg_functions::call`), wrapped by the
    // scan that evaluated it: feature_not_supported.
    if has("() is supported only as an item of a select with no from") {
        return "0A000";
    }
    if has("more than one row returned by a subquery used as an expression") {
        return "21000";
    }
    // `untranslatable_character`: `convert_to` of a character the target
    // encoding has no byte for (`pg_functions`, LATIN1).
    if has("has no equivalent in encoding") {
        return "22P05";
    }
    // A range's bounds (`range_ops`): `data_exception`, as PostgreSQL's
    // `range_serialize` and set operations report them; a bad bounds flag
    // argument is its syntax error.
    if has("range lower bound must be less than or equal to range upper bound")
        || has("result of range union would not be contiguous")
        || has("result of range difference would not be contiguous")
        || has("range constructor flags argument must not be null")
    {
        return "22000";
    }
    if has("invalid range bound flags")
        // A row-form `SET (a, b) = …` whose sides differ
        // (`sql_scan::row_assignments`), reached through an `ON CONFLICT`.
        || has("number of columns does not match number of values")
        || has("source for a multiple-column update item must be a sub-select or row() expression")
    {
        return "42601";
    }
    // A NULL cast to a `NOT NULL` domain (`domains::checked_cast`).
    if has(" does not allow null values") && has("domain ") {
        return "23502";
    }
    if has("could not reserve transaction ids") {
        return if has("(the disk is full)") { "53100" } else { "58030" };
    }
    // A partition that could not be opened for lack of file descriptors
    // (`partition::table::out_of_resources`): `insufficient_resources`, as
    // PostgreSQL reports running out of them. Early, for the reason above.
    if has("insufficient resources: partition") {
        return "53000";
    }
    // A collecting aggregate past PostgreSQL's size limit
    // (`aggregate::collect_value`), and a jsonb document past its own:
    // `program_limit_exceeded`, as PostgreSQL reports both.
    if has("total size of jsonb") && has("exceeds the maximum of") || has(" result exceeds the maximum of ") {
        return "54000";
    }
    // A join that outgrew its memory budget (`join::join_slots_limit`, `RDB_JOIN_MEMORY_MB`):
    // `out_of_memory`, as PostgreSQL reports work that cannot get memory.
    if has("out of memory: the join would hold more than") {
        return "53200";
    }
    // A statement the memory guard ended (`core::memory_guard`), or one
    // past its own `statement_memory` (`core::cancel::OVER_BUDGET`).
    if has("out of memory: the server passed its memory limit") || has("out of memory: this statement held more than") {
        return "53200";
    }
    // A reshape the map cannot do (docs/partitioning.md §6.2, P7: two
    // partitions that are not neighbours, a one-point split, a directory
    // that is no storage location): `invalid_parameter_value`. Early: the
    // message quotes the statement's key values and paths.
    if has("cannot reshape:") {
        return "22023";
    }
    // The partition rules (docs/partitioning.md §1.4, §1.5, §1b), decided
    // by their own words, whichever statement broke them: `CREATE …
    // PARTITION BY`, a conversion (`ALTER TABLE … PARTITION BY`), which
    // carries the refusal's text without its kind, or `ALTER` on a
    // partitioned table. Without them a conversion's refusal answered XX000.
    // Early: the messages quote column and table names.
    //
    // A key column dropped, retyped or made nullable: PostgreSQL's
    // `invalid_table_definition` ("cannot drop column … because it is part
    // of the partition key of relation …", "cannot alter column …").
    if (has("is a partition key column of") && (has("drop column") || has("alter column")))
        || has("drop not null on partition key column")
    {
        return "42P16";
    }
    // A unique key without every key column (PostgreSQL's "unique
    // constraint on partitioned table must include all partitioning
    // columns", 0A000), and the keys PostgreSQL takes and this engine does
    // not: a nullable, generated or JSON column, a type off the §1.4 list.
    if has("does not contain partition key column")
        || has("is nullable; a partition key column must be not null")
        || has("which cannot be a partition key")
        || has("a partition key cannot be of type")
    {
        return "0A000";
    }
    // A partition count out of range: `invalid_parameter_value`.
    if has("partitions must be between 1 and") || has("a partitioned table takes a whole number of partitions") {
        return "22023";
    }
    // The everyday functions' own errors (`rql::pg_functions`), with
    // PostgreSQL's codes. Early: they quote the argument text.
    if has("step size cannot equal zero")
        || has("field position must not be zero")
        || has("unrecognized encoding:")
        || has("invalid hexadecimal")
        || has("invalid base64 data")
        || has("argument list must have even number of elements")
        || has("cannot get array length of a")
        || has("too few arguments for format()")
        || has("format() type specifier")
    {
        return "22023";
    }
    if has("negative substring length not allowed") {
        return "22011";
    }
    if has("null character not permitted") || has("requested character too large") || has("requested length too large") {
        return "54000";
    }
    if has("cannot take square root of a negative number")
        || has("zero raised to a negative power is undefined")
        || has("raised to a non-integer power yields a complex result")
    {
        return "2201F";
    }
    if has("value overflows numeric format") {
        return "22003";
    }
    if has("aggregate functions are not allowed in transform expressions")
        || has("must appear in the group by clause or be used in an aggregate function")
        || has("subquery uses ungrouped column")
    {
        return "42803";
    }
    if has("window functions are not allowed in transform expressions")
        || has("groups mode requires an order by clause")
        || has("requires exactly one order by column")
        || has("frame start cannot be unbounded following")
        || has("frame end cannot be unbounded preceding")
    {
        return "42P20";
    }
    if has("filter is not implemented for non-aggregate window functions") {
        return "0A000";
    }
    // `array_subscript_error`: inner arrays of different shapes.
    if has("multidimensional arrays must have array expressions with matching dimensions") {
        return "2202E";
    }
    // A RANGE offset over a type with no distance (PostgreSQL's 42883).
    if has("range with offset preceding/following is not supported for column type") {
        return "42883";
    }
    if has("cannot use subquery in transform expression") {
        return "0A000";
    }
    if has("cannot take logarithm of") {
        return "2201E";
    }
    if has("null value not allowed for object key") {
        return "22004";
    }
    if has("malformed array literal") {
        return "22P02";
    }
    // `TRUNCATE` of a table another table's foreign key references, that
    // one not truncated with it: `feature_not_supported`, as PostgreSQL's.
    // Early: the message names the tables, and "references" or a table's
    // name could steer the branches below.
    if has("cannot truncate a table referenced in a foreign key constraint") {
        return "0A000";
    }
    // `INSERT … VALUES` arity (`lexer_ir::values_arity_error`):
    // PostgreSQL's syntax_error.
    if has("insert has more expressions than target columns")
        || has("insert has more target columns than expressions")
        || has("values lists must all be the same length")
        // `SET a = 1, a = 2` (`lexer_ur::parse_update_row`).
        || has("multiple assignments to same column")
    {
        return "42601";
    }

    // `reserved_name`: a table created under, or renamed to, the statement
    // temporaries' prefix (`cte::reserved_name_refusal`). Early: the message
    // quotes the name, and the name is the client's.
    if has("is reserved for the temporary tables a statement materialises") {
        return "42939";
    }
    // Collations (`core::rql::collation`), in PostgreSQL's words and codes.
    // Early: the message quotes the collation's name.
    if has_raw("collation \"") && has("does not exist") {
        return "42704";
    }
    if has("could not determine which collation to use") {
        return "42P22";
    }
    if has("collations are not supported by type") || has("collations are not supported by the type") {
        return "42804";
    }
    if has("nondeterministic collations are not supported")
        || has("is not supported with a case-insensitive collation")
        || has("over a column with a case-insensitive collation is not supported")
        || has("which has a case-insensitive collation, is not supported")
        || has("giving a column a case-insensitive collation is not supported")
    {
        return "0A000";
    }
    // A regular-expression flag PostgreSQL refuses: invalid_parameter_value,
    // also when a CHECK meets it.
    if has("regexp_like() does not support the") || has("invalid regular expression option") {
        return "22023";
    }
    // A CHECK no evaluator here can read: one code, 0A000, whatever words
    // the reader that refused it used (they mapped to 42601, 42703, XX000).
    if has("check constraint") && has("cannot be compiled") {
        return "0A000";
    }
    // A literal that is not JSON. Decided first, because the message quotes
    // the literal and the parser's reason, and either can contain the words
    // the branches below look for: `'{"relation x does not exist":'` would
    // otherwise come back as 42P01. Not a prefix test: the plan compiler
    // wraps the message ("could not compile the query plan: …").
    if has("invalid input syntax for type json") {
        return "22P02";
    }
    // `undefined_function`: no operator between the two types. Decided before
    // the "does not exist" branches below, which the names of the types could
    // otherwise steer.
    if has("operator does not exist") || (has("function ") && has(") does not exist")) {
        return "42883";
    }
    // `undefined_table`: `DROP TABLE a, missing` names a table that is not
    // there, as PostgreSQL words it.
    if raw.starts_with("table \"") && raw.ends_with("\" does not exist") {
        return "42P01";
    }
    // `ts_rank`'s weights, with PostgreSQL's codes.
    if raw == "array of weight must be one-dimensional" || raw == "array of weight is too short" {
        return "2202E";
    }
    if raw == "array of weight must not contain nulls" {
        return "22004";
    }
    if raw == "weight out of range" {
        return "22023";
    }
    // `string_data_length_mismatch`: `B'10' & B'1'`.
    if raw.starts_with("cannot and bit strings of different sizes")
        || raw.starts_with("cannot or bit strings of different sizes")
        || raw.starts_with("cannot xor bit strings of different sizes")
    {
        return "22026";
    }
    // `ambiguous_column`: a bare name more than one relation has.
    // The join planner's own words for it too ("column 'x' is ambiguous;
    // qualify it …"), which fell through to 42601.
    // Anchored on the raw message: the name is quoted, and the quoted text
    // is what `m` leaves out, so `column reference "` never matched in it
    // and the message answered XX000 (0A000 from a derived table).
    if (raw.starts_with("column reference \"") && raw.ends_with("\" is ambiguous"))
        || (has("column ") && has(" is ambiguous; qualify"))
    {
        return "42702";
    }
    if has("SELECT DISTINCT ON expressions must match initial ORDER BY expressions")
        || has("in an aggregate with DISTINCT, ORDER BY expressions must appear in argument list")
    {
        return "42P10";
    }
    // `invalid_column_reference`: an ON CONFLICT target no unique key
    // matches (a partitioned table's that leaves out a key column, S18).
    // Decided early: the message quotes the column names.
    if has("no unique or exclusion constraint matching the on conflict specification") {
        return "42P10";
    }
    // `invalid_column_reference` too: `GROUP BY 3` or `ORDER BY 3` past the
    // select list, or a UNION's result.
    if has(" position ") && (has("is not in the select list") || has("is not in the union")) {
        return "42P10";
    }
    // A foreign key's definition (phase 3 P4), in PostgreSQL's words, ahead
    // of the "foreign key … does not exist" rule below (23503) and the
    // relation rule, which the quoted names could reach:
    // `invalid_foreign_key` for a referenced column no unique key is
    // exactly, `undefined_column` for a column it names that is not there.
    if has("there is no unique constraint matching given keys for referenced table")
        || has("number of referencing and referenced columns for foreign key disagree")
        || has("foreign key referenced-columns list must not contain duplicates")
    {
        return "42830";
    }
    // A composite foreign key's clauses PostgreSQL refuses: `MATCH PARTIAL`
    // and a column list on an `ON UPDATE` action (0A000), a key over more
    // columns than an index may hold (54011), and an `ON DELETE SET` list
    // naming a column outside the key (42P10).
    if has("match partial not yet implemented") || (has("a column list with set ") && has("is only supported for on delete actions")) {
        return "0A000";
    }
    if has("keys in a foreign key") && has("cannot have more than") {
        return "54011";
    }
    if has("referenced in on delete set action must be part of foreign key") {
        return "42P10";
    }
    // `undefined_object`: `REFERENCES parent` with no column list, on a
    // parent with no primary key.
    if has("there is no primary key for referenced table") {
        return "42704";
    }
    if has("referenced in foreign key constraint does not exist") {
        return "42703";
    }
    // `datatype_mismatch`: a foreign key between columns of incompatible
    // types, in the engine's words (never a client's quoted text); a value
    // with no assignment cast to its column's type ("column \"d\" is of
    // type jsonb but expression is of type integer").
    if (has("foreign key constraint") && has("cannot be implemented") && has("are of incompatible types"))
        || has(" but expression is of type ")
        || has("cannot be cast automatically to type")
    {
        return "42804";
    }
    // A set operation over two type families (`set_ops`): "UNION types text
    // and bigint cannot be matched", also under the name of the CTE or the
    // derived table it failed in.
    if has(" types ") && has(" cannot be matched") {
        return "42804";
    }
    // `dependent_objects_still_exist`: DROP TABLE of a table other tables'
    // foreign keys reference, without CASCADE; DROP COLUMN of a referenced
    // column. Early: the message quotes table and constraint names.
    if has("because other objects depend on it")
        || has("because other objects depend on them")
        || (has("because constraint") && has("depends on it"))
    {
        return "2BP01";
    }
    // `invalid_table_definition`: a second PRIMARY KEY. Early: the message
    // quotes the table's name.
    if has("multiple primary keys for table") {
        return "42P16";
    }
    // `not_null_violation`: SET NOT NULL or ADD PRIMARY KEY over a NULL, in
    // PostgreSQL's words; ahead of the relation rule, which "of relation"
    // would otherwise reach.
    if has_raw("\" of relation \"") && has("contains null values") {
        return "23502";
    }
    // `undefined_object`: an index over a type with no operator class for
    // the method (`json`).
    if has("has no default operator class for access method") {
        return "42704";
    }
    // `undefined_object`: `ON CONFLICT ON CONSTRAINT` naming no constraint.
    // `DROP CONSTRAINT`'s "of relation" too, ahead of the relation rule.
    if has_raw("constraint \"") && (has_raw("\" for table \"") || has_raw("\" of relation \"")) && has("does not exist") {
        return "42704";
    }
    // A `SET` target that is no column (`ON CONFLICT … DO UPDATE SET nosuch
    // = 1`), ahead of the relation rule too.
    if message.starts_with("column \"") && has_raw("\" of relation \"") && message.ends_with("\" does not exist") {
        return "42703";
    }
    // `DROP INDEX` of an index a constraint owns (a primary key's, a unique
    // constraint's): PostgreSQL's dependent_objects_still_exist.
    if has("because constraint") && has("requires it") {
        return "2BP01";
    }
    // `55P03` is `lock_not_available`: a table-lock wait that outlasted
    // A DDL that would orphan its own transaction's row locks: object_in_use.
    if has("holds row locks on the table") {
        return "55006";
    }
    // `lock_timeout`, or a `NOWAIT` that found the lock held. Decided before
    // 57014, whose words ("canceling statement") the timeout's message shares,
    // as PostgreSQL's does.
    // A writer refused at a row another transaction holds (`FOR UPDATE`),
    // which this engine refuses at once where PostgreSQL would wait: the same
    // lock_not_available a NOWAIT gets, not XX000. Retrying it as a
    // serialization failure would spin while the holder's block stays open.
    if has("canceling statement due to lock timeout")
        || has("could not obtain lock on")
        || has("is locked by transaction")
    {
        return "55P03";
    }
    // `57014` is `query_canceled`, which is what a driver watches for to tell
    // "the server gave up on this" apart from "this statement is wrong".
    if has("canceling statement") {
        "57014"
    } else if has("deadlock detected") {
        // `40P01`, which drivers retry like `40001`: one party to the cycle
        // was failed so the others could proceed.
        "40P01"
    } else if has("could not serialize access")
        || has("reclaimed while the query was reading")
        // A uniqueness check that met another transaction's unfinished write
        // of the same key, and outlasted the replays meant to wait it out.
        // Nothing was applied, so re-running is the right response, and only
        // `40001` tells a client so. Two blocks that each insert a key the
        // other already wrote end here, where PostgreSQL would report a
        // deadlock.
        || has("is being written by another transaction")
    {
        // The reclaimed-row guard is a serialisation failure in the sense that
        // matters to a client: the statement applied nothing and re-running it
        // is the correct response. `40001` says exactly that, and every
        // Postgres-shaped retry loop already branches on it — which beats every
        // caller learning one more bespoke message to match on.
        "40001"
    } else if has("duplicate value for unique") || has("duplicate key value") {
        "23505"
    } else if has("violates foreign key constraint")
        || (has("foreign key") && has("does not exist"))
    {
        "23503"
    } else if has("violates not-null constraint") || has("not null") && has("null value") {
        "23502"
    } else if has("cannot affect row a second time") {
        // cardinality_violation.
        "21000"
    } else if has("violates check constraint") || (has("check constraint") && has("is violated by some row")) {
        "23514"
    } else if has("permission denied") || has("is not a superuser") {
        "42501"
    } else if has("missing from-clause entry for table") {
        "42P01"
    } else if (has("unknown type") && has("in a cast")) || (has_raw("type \"") && has("\" does not exist")) {
        // `x::nosuchtype`: undefined_object, as PostgreSQL's "type … does
        // not exist".
        "42704"
    } else if has("relation") && has("does not exist")
        || has("table not found")
        || (has("table ") && has(" not found"))
    {
        "42P01"
    } else if has("column") && has("does not exist")
        // The WHERE tokenizer's and the expression reader's words for a
        // name that is no column, when the name is one.
        || ((has("unknown identifier") && has("is not defined in the schema"))
            || has("is neither a column nor a value"))
            && names_one_identifier(message)
    {
        "42703"
    } else if has("constraint") && has("already exists") {
        // `duplicate_object`: a constraint's name is not a relation's,
        // though the message names its relation ("constraint \"c\" for
        // relation \"t\" already exists").
        "42710"
    } else if has("table already exists") || (has("relation") && has("already exists")) {
        "42P07"
    } else if has("column") && (has("already exists") || has("specified more than once")) {
        "42701"
    } else if has("too many column names were specified") {
        "42601"
    } else if has("already exists") {
        "42710"
    } else if has("value too long for type character") || has("value too long for type bpchar") {
        // A value past a declared `character(n)` / `character varying(n)`
        // length (`type_modifier::TextTypmod::assign`).
        "22001"
    } else if has("date/time field value out of range") || has("timestamp out of range") {
        // Before the generic "out of range": a date/time field is 22008,
        // and so is a timestamp past PostgreSQL's range.
        "22008"
    } else if has("invalid input syntax for type timestamp")
        || has("invalid input syntax for type date")
        || has("invalid input syntax for type time")
        || has("invalid input syntax for type interval")
        // `to_date`/`to_timestamp` reading text its template does not fit:
        // `invalid value "abc" for "YYYY"` (the quoted parts are dropped
        // before matching, so the needle is what is left around them).
        || (has("invalid value") && has(" for "))
    {
        // PostgreSQL's `invalid_datetime_format`, not the generic 22P02.
        "22007"
    } else if has("out of range") || has("numeric field overflow") {
        "22003"
    } else if has("division by zero") {
        "22012"
    } else if has("duplicate json object key value") {
        "22030"
    } else if has("must return single scalar item") {
        "2203F"
    } else if has("invalid regular expression") {
        "2201B"
    } else if has("statement too complex") {
        "54001"
    } else if has("invalid hexadecimal") {
        // `byteain`'s hex errors are `invalid_parameter_value`.
        "22023"
    } else if has("invalid input syntax")
        || has("invalid cidr value")
        || has("could not parse")
        || has("cannot parse")
        || has("malformed array literal")
    {
        "22P02"
    } else if has("in column generation expression") && has("subquery") {
        // PostgreSQL's own codes for a generation expression it refuses:
        // a subquery is a missing feature, the rest a bad definition.
        "0A000"
    } else if has("nextval: reached maximum value") || has("nextval: reached minimum value") {
        // A sequence at its bound with no CYCLE.
        "2200H"
    } else if has("is not yet defined in this session") {
        // `currval`/`lastval` before any `nextval`.
        "55000"
    } else if has("setval: value") && has("is out of bounds for sequence") {
        "22003"
    } else if has("both default and identity specified") || has("drop identity instead") {
        // PostgreSQL's codes for an identity declaration it refuses.
        "42601"
    } else if has("identity column type must be") {
        "22023"
    } else if has("both default and generation expression") {
        // PostgreSQL reports the two clauses together as a syntax error.
        "42601"
    } else if has("generation expression") {
        "42P17"
    } else if has("can only be updated to default") || has("cannot insert a non-default value") {
        // `generated_always`: a value written to a generated column.
        "428C9"
    } else if has(" is not allowed with ") {
        // A row lock on rows that are not table rows: "FOR UPDATE is not
        // allowed with DISTINCT clause", PostgreSQL's 0A000.
        "0A000"
    } else if has("not supported") || has("unsupported") || has("not a supported") {
        // The last is the row-lock parser's: "'FOR UPDATE NOWAIT SKIP
        // LOCKED' is not a supported locking clause", which was XX000.
        "0A000"
    } else if has("syntax error") || has("unexpected") || has("expected ") {
        "42601"
    } else {
        "XX000"
    }
}

fn read_cstring_owned(bytes: &[u8], start: usize) -> io::Result<(String, usize)> {
    if start > bytes.len() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid cstring offset",
        ));
    }
    let rel_end = bytes[start..]
        .iter()
        .position(|&b| b == 0)
        .unwrap_or(bytes.len() - start);
    let end = start + rel_end;
    let s = std::str::from_utf8(&bytes[start..end])
        .unwrap_or("")
        .to_string();
    let next = (end + 1).min(bytes.len());
    Ok((s, next))
}

/// A Parse or Bind the server could not read ends the connection, as in
/// PostgreSQL, but says why: a FATAL 08P01 to the client and a warning in the
/// log. It used to close with neither, logged only at debug level, so a
/// driver read "expected to read 5 bytes, got 0 bytes at EOF" and the server's
/// log showed nothing. Any other error (the socket itself) is passed on as is.
async fn malformed_message<S>(stream: &mut S, kind: &str, error: io::Error) -> io::Error
where
    S: AsyncWrite + Unpin,
{
    if error.kind() == io::ErrorKind::InvalidData {
        let message = format!("malformed {kind} message: {error}");
        log::warn!("pgwire: {message}; closing the connection");
        let _ = send_fatal_error_response(stream, "08P01", &message).await;
    }
    error
}

/// A count in a Parse or Bind message: an Int16 on the wire that PostgreSQL
/// reads unsigned (`pq_getmsgint(msg, 2)`), so up to 65,535 parameters. Read
/// signed, 39,000 parameters were -26,536: Bind then ran out of message and
/// the connection dropped, and a result-format count that large asked for an
/// impossible allocation.
fn read_count_from(bytes: &[u8], start: usize) -> io::Result<(usize, usize)> {
    let (count, end) = read_i16_be_from(bytes, start)?;
    Ok((count as u16 as usize, end))
}

fn read_i16_be_from(bytes: &[u8], start: usize) -> io::Result<(i16, usize)> {
    let end = start + 2;
    if bytes.len() < end {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "unexpected EOF"));
    }
    let mut buf = [0u8; 2];
    buf.copy_from_slice(&bytes[start..end]);
    Ok((i16::from_be_bytes(buf), end))
}

fn read_i32_be_from(bytes: &[u8], start: usize) -> io::Result<(i32, usize)> {
    let end = start + 4;
    if bytes.len() < end {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "unexpected EOF"));
    }
    let mut buf = [0u8; 4];
    buf.copy_from_slice(&bytes[start..end]);
    Ok((i32::from_be_bytes(buf), end))
}

/// Which statement ran, reduced to what the command tag depends on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PurposeKind {
    CreateTable,
    /// `CREATE TABLE … AS`: tagged `SELECT n` when it wrote rows, as
    /// PostgreSQL does, and `CREATE TABLE AS` when it wrote none (`WITH NO
    /// DATA`, or `IF NOT EXISTS` finding the table).
    CreateTableAs,
    DropTable,
    AlterTable,
    CreateIndex,
    DropIndex,
    Vacuum,
    LockTable,
    Truncate,
    InsertRow,
    UpdateRow,
    DeleteRow,
    QueryRows,
    Other,
}

/// The `CommandComplete` tag PostgreSQL sends for a statement.
///
/// A client reads this back to confirm which statement ran — migration runners
/// and `psql` both display it — so tagging everything `OK` loses information a
/// real client uses.
fn command_tag(kind: PurposeKind, rows_affected: Option<u64>) -> String {
    match (kind, rows_affected) {
        (PurposeKind::CreateTable, _) => "CREATE TABLE".to_string(),
        (PurposeKind::CreateTableAs, Some(n)) => format!("SELECT {}", n),
        (PurposeKind::CreateTableAs, None) => "CREATE TABLE AS".to_string(),
        (PurposeKind::DropTable, _) => "DROP TABLE".to_string(),
        // PostgreSQL tags add, drop and rename alike.
        (PurposeKind::AlterTable, _) => "ALTER TABLE".to_string(),
        (PurposeKind::CreateIndex, _) => "CREATE INDEX".to_string(),
        (PurposeKind::DropIndex, _) => "DROP INDEX".to_string(),
        (PurposeKind::Vacuum, _) => "VACUUM".to_string(),
        (PurposeKind::LockTable, _) => "LOCK TABLE".to_string(),
        (PurposeKind::Truncate, _) => "TRUNCATE TABLE".to_string(),
        (PurposeKind::InsertRow, Some(n)) => format!("INSERT 0 {}", n),
        (PurposeKind::UpdateRow, Some(n)) => format!("UPDATE {}", n),
        (PurposeKind::DeleteRow, Some(n)) => format!("DELETE {}", n),
        // Conventional tags when the engine reported no count.
        (PurposeKind::InsertRow, None) => "INSERT 0 0".to_string(),
        (PurposeKind::UpdateRow, None) => "UPDATE 0".to_string(),
        (PurposeKind::DeleteRow, None) => "DELETE 0".to_string(),
        _ => "OK".to_string(),
    }
}

async fn handle_simple_query<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    query: &str,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // A walsender command or a slot function (`logical_replication`): not
    // SQL the statement path reads.
    #[cfg(feature = "logical_replication")]
    if logical_replication::is_command(query) {
        return Box::pin(logical_replication::handle_command(database, state, stream, query)).await;
    }
    // The simple query protocol may carry several statements separated by ';'.
    // Splitting on the character alone cut inside string literals and comments:
    // a migration whose comment ended a sentence with a semicolon — "identifies
    // the same rows;" — was chopped in half, and the leading fragment parsed as
    // nothing, reported as "syntax error or unsupported query" about a
    // perfectly good statement.
    // Escape and dollar-quoted strings become standard strings before the
    // splitter or anything after it reads the text; see `sql_scan`.
    let normalized = match crate::core::sql_scan::normalize_string_literals(query) {
        Ok(text) => text,
        Err(e) => {
            fail_statement(state, stream, "22025", &e).await?;
            let status = state.ready_status();
            return send_ready_for_query(stream, status).await;
        }
    };
    let statements = split_statements(&normalized);
    // A string holding no statement, only comments or blanks, is answered
    // with EmptyQueryResponse, as PostgreSQL answers it: `pg_restore` sends a
    // dump's header comment alone so. With ReadyForQuery alone, libpq had no
    // result to give and reported a failure with an empty message, which
    // `pg_restore --exit-on-error` stopped on.
    if statements.is_empty() {
        send_message(stream, b'I', &[]).await?;
        let status = state.ready_status();
        return send_ready_for_query(stream, status).await;
    }

    // Several statements outside a block are one implicit transaction, as in
    // PostgreSQL: they commit together, or a failure rolls back the ones
    // before it too. Each used to commit as it ran, so a string whose third
    // statement failed kept its first two. A string holding transaction
    // control, or a statement that refuses a block, runs statement by
    // statement as before (`opens_an_implicit_block`).
    // A multi-action ALTER TABLE alone too: one statement, all of its
    // actions or none. Run action by action, a failure left the earlier ones
    // applied (a column dropped, its data gone, under an error).
    // Never one a block refuses: a partition restructure's `FOR (…), FOR (…)`
    // is commas, not actions.
    if (statements.len() > 1
        || (state.default_isolation == IsolationLevel::Serializable && !statements.is_empty())
        || statements.first().is_some_and(|stmt| certified_ddl(stmt))
        || (statements.len() == 1 && crate::core::sql_scan::is_multi_action_alter(&statements[0])))
        && statements.iter().all(|stmt| opens_an_implicit_block(stmt))
        && state.transaction.is_none()
    {
        open_implicit_block(database, state);
    }

    // Where each statement starts in the client's text, for an error's
    // position: only where the text was not rewritten before the split.
    let positioned = *normalized == *query;
    let mut cursor = 0usize;
    for stmt in statements {
        let trimmed = stmt.trim_start();
        let lead = stmt.len() - trimmed.len();
        state.error_base = match query.get(cursor..).and_then(|rest| rest.find(trimmed)) {
            Some(at) if positioned => {
                let start = cursor + at;
                cursor = start + trimmed.len();
                // The recorded statement keeps its leading blanks, which
                // its own positions count.
                Some(query[..start].chars().count().saturating_sub(stmt[..lead].chars().count()))
            }
            _ => None,
        };
        let ran = execute_text_statement(database, state, stream, &stmt).await;
        state.error_base = Some(0);
        ran?;
        // PostgreSQL stops a multi-statement string at the first failure.
        // Inside a block the poisoning refuses the rest; outside one nothing
        // did, so a migration sent as one string had its first statement fail
        // and the remainder applied anyway — a partial migration reported,
        // statement by statement, as an error followed by successes.
        if state.statement_failed {
            break;
        }
        note_ran_in_implicit_block(state);
    }
    close_implicit_block(database, state, stream).await?;

    let status = state.ready_status();
    send_ready_for_query(stream, status).await?;
    Ok(())
}

/// Splits a simple-query payload into statements on top-level semicolons.
///
/// A `;` inside a string literal, a quoted identifier, or a comment is text,
/// not a separator. Fragments that hold nothing but comments or whitespace are
/// dropped rather than sent on to be rejected.
pub(crate) fn split_statements(query: &str) -> Vec<String> {
    let bytes = query.as_bytes();
    let mut out = Vec::new();
    let mut start = 0usize;
    let mut i = 0usize;
    let mut quote: Option<u8> = None;

    while i < bytes.len() {
        let c = bytes[i];
        if let Some(q) = quote {
            if c == q {
                quote = None;
            }
            i += 1;
            continue;
        }
        match c {
            b'\'' | b'"' => {
                quote = Some(c);
                i += 1;
            }
            // `$$ … $$` and `$tag$ … $tag$`, a function's body: a `;` inside
            // ends no statement. Split there, `CREATE FUNCTION … AS $$ BEGIN
            // RETURN 1; END $$` reached the parser as two broken halves.
            b'$' if crate::core::sql_scan::dollar_tag_len(bytes, i).is_some() => {
                i = crate::core::sql_scan::dollar_quote_end(bytes, i).unwrap_or(bytes.len());
            }
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                i += 2;
                while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                    i += 1;
                }
                i = (i + 2).min(bytes.len());
            }
            b';' => {
                out.push(query[start..i].to_string());
                i += 1;
                start = i;
            }
            _ => i += 1,
        }
    }
    if start < query.len() {
        out.push(query[start..].to_string());
    }

    out.into_iter()
        .filter(|s| {
            // Comment-only fragments carry no statement.
            !crate::core::rql::lexer_s1::strip_sql_comments(s)
                .trim()
                .is_empty()
        })
        .map(|s| s.trim().to_string())
        .collect()
}

/// The remainder of `lower` after `keyword`, if it starts with it as whole words.
///
/// Compares against the lowercased statement but returns a slice of it, so the
/// caller still has to take the name from the original text if case matters —
/// which for a savepoint name it does not here, because names are matched
/// case-insensitively throughout.
fn strip_keyword<'a>(lower: &'a str, keyword: &str) -> Option<&'a str> {
    let rest = lower.strip_prefix(keyword)?;
    // A keyword has to end at a word boundary, or `RELEASEFOO` would parse as
    // `RELEASE foo`.
    if rest.is_empty() || rest.starts_with(|c: char| c.is_whitespace()) {
        Some(rest.trim())
    } else {
        None
    }
}

/// The identifier in a savepoint clause, unquoted.
fn savepoint_name(rest: &str) -> Option<String> {
    let name = rest.trim().trim_end_matches(';').trim();
    if name.is_empty() {
        return None;
    }
    // Only the first word: `ROLLBACK TO SAVEPOINT x` may be followed by nothing
    // else, but a trailing token should not silently become part of the name.
    let first = name.split_whitespace().next()?;
    let unquoted = first.trim_matches('"');
    if unquoted.is_empty() {
        None
    } else {
        Some(unquoted.to_string())
    }
}

/// The arguments of `SET CONSTRAINTS` (lower-cased): `None` for `ALL`, or
/// the constraint names (unquoted, schema dropped), and whether `DEFERRED`.
fn set_constraints_args(rest: &str) -> Option<(Option<Vec<String>>, bool)> {
    let rest = rest.trim().trim_end_matches(';').trim();
    let (list, mode) = rest.rsplit_once(char::is_whitespace)?;
    let deferred = match mode {
        "deferred" => true,
        "immediate" => false,
        _ => return None,
    };
    let list = list.trim();
    if list == "all" {
        return Some((None, deferred));
    }
    let mut names = Vec::new();
    for name in list.split(',') {
        let name = name.trim();
        let last = name.rsplit('.').next().unwrap_or(name).trim().trim_matches('"');
        if last.is_empty() {
            return None;
        }
        names.push(last.to_string());
    }
    Some((Some(names), deferred))
}

/// Answers `BEGIN` / `COMMIT` / `ROLLBACK` against the transaction manager.
///
/// These used to be accepted and ignored, which is the most dangerous thing a
/// database can do with them: an application that wrapped work in a transaction
/// and rolled it back had already committed every statement.
///
/// Opens a block on the session with the given characteristics.
fn open_block(
    database: &Arc<Database>,
    state: &mut SessionState,
    level: IsolationLevel,
    read_only: bool,
) {
    let id = database.transactions.begin();
    fix_snapshot(database, id, level);
    crate::core::rql::deferred_constraints::begin_block(database, id);
    state.transaction = Some(SessionTransaction {
        id,
        notifies: Vec::new(),
        // A chained block starts fresh: `SET LOCAL` belongs to the block that
        // ran it, and `COMMIT AND CHAIN` carries the characteristics over, not
        // the settings.
        local_synchronous_commit: None,
        local_idle_in_transaction: None,
        local_idle_session: None,
        local_default_isolation: None,
        local_default_read_only: None,
        local_settings: HashMap::new(),
        queried: false,
        level,
        read_only,
        savepoints: Vec::new(),
        ddl_mark: None,
        failed: false,
        implicit: false,
        ran: 0,
        // The message that opened the block, as PostgreSQL stamps it.
        started_us: state.message_us,
        aborted: false,
        database: database.clone(),
        owner: crate::core::mvcc::owner::OwnerRelease::for_root(&database.row_locks, id),
    });
}

/// Whether `sql` is a schema change that runs in an implicit block of its
/// own under certified replication: its commit can fail certification (or
/// find no leader), and only a block undoes a schema change that does not
/// commit (`block_ddl`). Autocommitted, it stayed on this node alone.
pub(crate) fn certified_ddl(sql: &str) -> bool {
    #[cfg(feature = "sharding_raft")]
    {
        crate::core::shard::certified::enabled() && crate::core::shard::capture::is_ddl(sql)
    }
    #[cfg(not(feature = "sharding_raft"))]
    {
        let _ = sql;
        false
    }
}

/// Opens the implicit block a batch's statements share (see
/// `SessionTransaction::implicit`), with the session's characteristics.
fn open_implicit_block(database: &Arc<Database>, state: &mut SessionState) {
    open_block(database, state, state.default_isolation, state.default_read_only);
    if let Some(t) = state.transaction.as_mut() {
        t.implicit = true;
    }
}

/// Whether `sql` may run inside an implicit block with the rest of its batch.
///
/// Not transaction control, which manages blocks itself (a batch that opens
/// with `BEGIN` is that block, characteristics and all), and not a statement
/// that refuses to run inside one or acts outside the database's
/// transactions: `CREATE`/`DROP`/`ALTER DATABASE`, `IMPORT`, `VACUUM`,
/// `CHECKPOINT`, `COPY`. A batch holding any of those runs statement by
/// statement, as before.
fn opens_an_implicit_block(sql: &str) -> bool {
    // Asked at every `Execute` outside a block, so it allocates nothing.
    let mut words = sql
        .trim_start()
        .trim_start_matches('(')
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .filter(|w| !w.is_empty());
    let first = words.next().unwrap_or("");
    let is = |word: &str, any: &[&str]| any.iter().any(|w| word.eq_ignore_ascii_case(w));
    let control = is(
        first,
        &["BEGIN", "START", "COMMIT", "END", "ROLLBACK", "ABORT", "SAVEPOINT", "RELEASE", "PREPARE"],
    );
    let outside = is(first, &["IMPORT", "VACUUM", "CHECKPOINT", "COPY"])
        // A vault's PURGE or ROTATE KEY, which a block refuses (25001): they
        // change keys at once, past any rollback.
        || (is(first, &["VAULT"]) && words.clone().any(|w| is(w, &["PURGE", "ROTATE"])))
        || (is(first, &["CREATE", "DROP", "ALTER"]) && words.next().is_some_and(|w| w.eq_ignore_ascii_case("DATABASE")))
        // A partition restructure, which a block refuses (25001): only
        // parsed when a word could make it one.
        || (is(first, &["CREATE", "ALTER"])
            && words.any(|w| is(w, &["PARTITION", "PARTITIONS", "ISOLATE", "SPLIT"]))
            && crate::core::partition::reshape::restructure_verb(sql).is_some());
    !first.is_empty() && !control && !outside
}

/// Commits a block that has not failed: the block's rows on the other
/// storage locations synced first, then the outcome record, then (unless
/// this session set `synchronous_commit = off`) the sync durability was
/// promised at, the owner's table locks released after the last durability
/// step (finding L4), and the writes published. Shared by `COMMIT` and the
/// `Sync` that ends an implicit block.
///
/// On a failure the transaction is rolled back and released, and the error
/// to report is returned: a commit whose rows or outcome could not be made
/// durable is not a commit.
async fn commit_block(
    database: &Arc<Database>,
    state: &SessionState,
    mut t: SessionTransaction,
) -> Result<(), (&'static str, String)> {
    // The block's notifications, sent once it has committed (`notify`).
    let notifies = std::mem::take(&mut t.notifies);
    let committed = Box::pin(commit_block_inner(database, state, t)).await;
    // 08007 is a block that committed here and whose peers did not
    // acknowledge it in time: committed, so its notifications go.
    if committed.is_ok() || matches!(committed, Err(("08007", _))) {
        for (channel, payload) in &notifies {
            notify::publish(database.id, state.backend_pid, channel, payload);
        }
    }
    committed
}

async fn commit_block_inner(
    database: &Arc<Database>,
    state: &SessionState,
    t: SessionTransaction,
) -> Result<(), (&'static str, String)> {
    // Did the block put anything on disk? Asked before the commit, which
    // retires the transaction and forgets the answer.
    //
    // A block that only read needs no durable outcome record: nothing on disk
    // carries its id, so a restart that finds no record of it reads it as
    // aborted, which is the truth. A read-only block therefore commits
    // without touching the disk at all. This is the runtime answer, not the
    // `READ ONLY` the session may have declared — a block that declared
    // nothing and wrote nothing gets the same saving.
    // Certified replication doomed it (a foreign write to its rows): it is
    // aborted already, and its COMMIT fails, written or not.
    if database.certified_doomed(t.id) {
        database.block_ddl_abort(t.id).await;
        database.abort_transaction(t.id);
        t.owner.release();
        return Err((
            "40001",
            "could not serialize access: a transaction committed on another node wrote the same rows; retry".to_string(),
        ));
    }
    // Foreign keys deferred to COMMIT (`deferred_constraints`), checked
    // against the block's final rows; a violation rolls it back.
    let deferred = crate::core::rql::deferred_constraints::take_pending(database, t.id);
    if !deferred.is_empty() {
        if let Err(message) = crate::core::rql::deferred_constraints::validate_all(database, t.id, &deferred).await {
            database.block_ddl_abort(t.id).await;
            let wrote = database.transactions.wrote_family(t.id);
            database.abort_transaction(t.id);
            if wrote {
                flush_outcomes(database);
            }
            t.owner.release();
            let code = match sqlstate_for(&message) {
                "XX000" => "23503",
                code => code,
            };
            return Err((code, message));
        }
    }
    crate::core::rql::deferred_constraints::end_block(database, t.id);
    // A serializable block that is the pivot of a dangerous structure
    // (`mvcc::ssi`): it rolls back instead. Passing marks it as committing,
    // and a failure further down ends in `abort_transaction`, which forgets
    // it.
    if !database.transactions.ssi.precommit(t.id) {
        database.block_ddl_abort(t.id).await;
        database.abort_transaction(t.id);
        t.owner.release();
        return Err(("40001", crate::core::mvcc::ssi::FAILURE.to_string()));
    }
    let wrote = database.transactions.wrote_family(t.id);

    if !wrote {
        let family = database.commit_transaction(t.id);
        run_deferred_drops(database, t.id).await;
        database.block_ddl_commit(t.id).await;
        t.owner.release();
        return database.publish_transaction(family).await.map_err(|e| ("08007", e));
    }

    // The block's rows on the other storage locations are synced before the
    // commit: once committed, any session's root flush can carry the outcome
    // to disk, and it must not get there ahead of them. See
    // `Database::commit_written_transaction`.
    let family = match database.commit_written_transaction(t.id) {
        Ok(family) => family,
        Err(e) => {
            log::error!("Could not make the block's rows durable: {}", e);
            database.block_ddl_abort(t.id).await;
            database.abort_transaction(t.id);
            flush_outcomes(database);
            t.owner.release();
            let message = format!("could not commit: the rows written could not be made durable ({})", e);
            // 58030 unless the message names a better code: a refused id
            // reservation on a full disk is 53100.
            let code = match sqlstate_for(&message) {
                "XX000" => "58030",
                code => code,
            };
            return Err((code, message));
        }
    };

    // The outcome record goes into the log without a sync of its own, and
    // the sync below covers it along with the block's rows. Everything
    // written inside the block deferred its sync so the block pays one
    // instead of one per row, and the outcome now rides along on that same
    // one rather than adding a second.
    //
    // A commit whose outcome record cannot be written is not a commit: a
    // restart would read the transaction as unfinished and its rows as
    // debris. Reporting success would be reporting a write that silently is
    // not there, so this fails and rolls back — which is what the restart
    // would have concluded anyway.
    if let Err(e) = database.transactions.flush_deferred() {
        log::error!("Could not record the transaction outcome: {}", e);
        database.block_ddl_abort(t.id).await;
        database.abort_transaction(t.id);
        t.owner.release();
        return Err((
            "58030",
            format!(
                "could not commit: the transaction outcome could not be made durable ({}); it has \
                 been rolled back",
                e
            ),
        ));
    }

    // This is the point durability was promised, so this is where it is
    // taken. A failure is reported as a failed commit rather than silently
    // downgraded.
    //
    // Unless this session set `synchronous_commit = off`, in which case the
    // promise was never made: the records are in the log and the log writer
    // syncs them within `wal_writer_delay_ms`.
    if state.synchronous_commit() {
        if let Err(e) = database.sync_own_location() {
            log::error!("Could not make the block's rows durable: {}", e);
            database.block_ddl_abort(t.id).await;
            database.abort_transaction(t.id);
            flush_outcomes(database);
            t.owner.release();
            return Err((
                "58030",
                format!("could not commit: the rows written could not be made durable ({})", e),
            ));
        }
    }

    // The block's deferred drops (`deferred_drops`) are its last statements,
    // run once its commit is durable and under its locks: a ROLLBACK, or a
    // crash before the commit, never touched the tables, and a failure to
    // make the commit durable rolls back a block whose tables are all still
    // there. Run before it, such a failure left them dropped.
    run_deferred_drops(database, t.id).await;

    // The last durability step is done: the block's DDL copies are not
    // needed any more, and its table locks go now, before the reply
    // (finding L4).
    database.block_ddl_commit(t.id).await;
    t.owner.release();
    // Durable, so the block's writes may now go to the other instances.
    // Before the flush they could have been published and then rolled back
    // here. Under strict replication a block its peers missed is reported
    // (08007): it committed here.
    database.publish_transaction(family).await.map_err(|e| ("08007", e))
}

/// A committed block's deferred drops, each run under its locks. The
/// commit is durable already, so one that fails cannot fail it: it is
/// logged, and its intent stays for the next open to finish
/// (`block_ddl::Recovered::DropCommitted`), as one a crash cut short is.
async fn run_deferred_drops(database: &Arc<Database>, root: crate::core::mvcc::TxId) {
    for drop in database.block_drops_take(root, None) {
        let resp = crate::core::rql::executor::execute_in_txn(QueryPurpose::DropTable(drop.sql.clone()), database.clone(), root).await;
        if resp.first() == Some(&3) {
            log::error!(
                "The transaction committed, but dropping \"{}\" failed ({}); the next start finishes the drop",
                drop.table,
                String::from_utf8_lossy(&resp[1..])
            );
            continue;
        }
        drop.done();
    }
}

/// A block's `DROP TABLE [IF EXISTS] a, … [CASCADE]` as the single-table
/// drops to run at its commit, `(table, sql)`; `None` for any other
/// statement. Every kind of table is deferred: plain, partitioned, on a
/// key/value store (a deferral copies nothing, so none needs to be one a
/// block can hold aside). Dropped at once, a rolled-back drop of a
/// partitioned table destroyed it and its rows.
///
/// Checked now, as the drop would check them: a missing table (one this
/// block's earlier drop is pending for counts as missing) without `IF
/// EXISTS` is 42P01, a foreign key from a table outside the list without
/// `CASCADE` 2BP01. A table some listed table's key references is dropped
/// with `CASCADE`, which takes only that key.
///
/// Dropped at once, a rolled-back `DROP TABLE` destroyed the table and its
/// rows; the only warning went to the server log.
fn deferred_drops(
    database: &Database,
    root: crate::core::mvcc::TxId,
    stmt: &str,
) -> Option<Result<Vec<(String, String)>, (&'static str, String)>> {
    use crate::core::rql::lexer_alter::{expand_multi_drop, parse_drop_table};
    let mut words = stmt.split_whitespace();
    let (first, second) = (words.next()?, words.next()?);
    if !first.eq_ignore_ascii_case("DROP") || !second.eq_ignore_ascii_case("TABLE") {
        return None;
    }
    let trimmed = stmt.trim().trim_end_matches(';').trim_end();
    let each = expand_multi_drop(trimmed).unwrap_or_else(|| vec![trimmed.to_string()]);
    let several = each.len() > 1;
    let cascade = trimmed.split_whitespace().next_back().is_some_and(|w| w.eq_ignore_ascii_case("CASCADE"));
    let pending = database.block_drops_pending(root);
    let mut present: Vec<String> = Vec::new();
    for one in &each {
        let (name, if_exists) = parse_drop_table(one).ok()?;
        let dropped = pending.iter().any(|p| p.eq_ignore_ascii_case(&name));
        if !dropped && (database.has_table(&name) || database.is_partitioned(&name)) {
            if !present.iter().any(|p| p.eq_ignore_ascii_case(&name)) {
                present.push(name);
            }
        } else if !if_exists {
            return Some(Err(("42P01", format!("table \"{name}\" does not exist"))));
        } else {
            crate::core::notice::push("NOTICE", "00000", format!("table \"{name}\" does not exist, skipping"));
        }
    }
    if !cascade {
        for table in &present {
            for child in database.fk_children(table) {
                // A child this block has already dropped (its drop is pending
                // until COMMIT) no longer depends on the table: `BEGIN; DROP
                // TABLE child; DROP TABLE parent; COMMIT` is how a migrator
                // drops in key order, and was refused with 2BP01.
                let child_dropped = pending.iter().any(|p| p.eq_ignore_ascii_case(&child));
                if !child.eq_ignore_ascii_case(table)
                    && !child_dropped
                    && !present.iter().any(|p| p.eq_ignore_ascii_case(&child))
                {
                    let message = if several {
                        format!(
                            "cannot drop desired object(s) because other objects depend on them: a foreign key on \
                             table {child} references {table} (HINT: use DROP ... CASCADE to drop the dependent objects too)"
                        )
                    } else {
                        format!(
                            "cannot drop table {table} because other objects depend on it: a foreign key on table \
                             {child} references it (HINT: use DROP ... CASCADE to drop the dependent objects too)"
                        )
                    };
                    return Some(Err(("2BP01", message)));
                }
            }
        }
    }
    Some(Ok(present
        .into_iter()
        .map(|table| {
            let keyed = database.fk_children(&table).iter().any(|c| !c.eq_ignore_ascii_case(&table));
            let quoted = crate::core::rql::ctas::quote_ident(&table);
            let sql = if cascade || keyed { format!("DROP TABLE {quoted} CASCADE") } else { format!("DROP TABLE {quoted}") };
            (table, sql)
        })
        .collect()))
}

/// The table a block's `CREATE TABLE` creates, when the block has a drop of
/// that name pending.
fn created_over_pending_drop(database: &Database, root: crate::core::mvcc::TxId, stmt: &str) -> Option<String> {
    let words: Vec<&str> = stmt.split_whitespace().take(7).collect();
    let is = |i: usize, w: &str| words.get(i).is_some_and(|x| x.eq_ignore_ascii_case(w));
    // `CREATE TABLE`, `CREATE LEDGER TABLE`, `CREATE VAULT`: each makes a
    // table under its name.
    // `ALTER TABLE t2 RENAME TO t` over a block's pending drop of `t` (n8n's
    // "rebuild a table" migrations): the new name is taken the same way.
    if is(0, "ALTER") && is(1, "TABLE") {
        let all: Vec<&str> = stmt.trim().trim_end_matches(';').split_whitespace().collect();
        let n = all.len();
        if n >= 6 && all[n - 3].eq_ignore_ascii_case("RENAME") && all[n - 2].eq_ignore_ascii_case("TO") {
            let target = crate::core::sql_scan::bare_name(all[n - 1]);
            return database
                .block_drops_pending(root)
                .into_iter()
                .find(|d| d.eq_ignore_ascii_case(&target));
        }
        return None;
    }
    let name_at = if !is(0, "CREATE") {
        return None;
    } else if is(1, "TABLE") || is(1, "VAULT") {
        2
    } else if is(1, "LEDGER") && is(2, "TABLE") {
        3
    } else {
        return None;
    };
    let pending = database.block_drops_pending(root);
    if pending.is_empty() {
        return None;
    }
    // Its name by the parser where it reads the statement; by the word
    // after the keyword where it does not: a declaration of encrypted
    // columns (`ENCRYPTED WITH VAULT`, rewritten only later) and the ledger
    // and vault forms are not its grammar, and over a pending drop of
    // their name they were refused as "already exists".
    let created = match crate::core::rql::lexer_ct::create_table_with_reason(&QueryPurpose::CreateTable(stmt.to_string())).0 {
        Some(ct) if name_at == 2 && is(1, "TABLE") => ct.table_name,
        _ => {
            let at = if is(name_at, "IF") && is(name_at + 1, "NOT") && is(name_at + 2, "EXISTS") { name_at + 3 } else { name_at };
            let raw = words.get(at)?.split('(').next()?;
            let name = crate::core::sql_scan::bare_name(raw);
            if name.is_empty() {
                return None;
            }
            name
        }
    };
    pending.into_iter().find(|p| p.eq_ignore_ascii_case(&created))
}

/// A statement of the open implicit block completed (see
/// `SessionTransaction::ran`); nothing outside one or after its failure.
fn note_ran_in_implicit_block(state: &mut SessionState) {
    if let Some(t) = state.transaction.as_mut().filter(|t| t.implicit && !t.failed) {
        if !state.statement_failed {
            t.ran += 1;
        }
    }
}

/// Tells the client that the `ran` statements an implicit block completed
/// were rolled back with the one that failed: each was answered as a
/// success, and a script's earlier statements looked to have stayed (a
/// role it created, then found missing). Not PostgreSQL's: it says
/// nothing, and a client reading only the error cannot tell.
async fn send_rolled_back_notice<S>(stream: &mut S, ran: usize) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    if ran == 0 {
        return Ok(());
    }
    send_notice(
        stream,
        "00000",
        &format!(
            "{} before the one that failed {} rolled back with it: several statements sent as one \
             request (or one batch) run as one transaction",
            if ran == 1 { "the statement".to_string() } else { format!("the {ran} statements") },
            if ran == 1 { "was" } else { "were" }
        ),
    )
    .await
}

/// Ends the implicit block open at a batch's end, if one is: committed, or,
/// when a statement in it failed, rolled back (its error has already
/// aborted it, R3). A failed commit is reported here, before the batch's
/// `ReadyForQuery`.
async fn close_implicit_block<S>(database: &Arc<Database>, state: &mut SessionState, stream: &mut S) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    if !state.transaction.as_ref().is_some_and(|t| t.implicit) {
        return Ok(());
    }
    let Some(t) = state.transaction.take() else {
        return Ok(());
    };
    state.end_block_settings(&t);
    if t.failed {
        database.block_ddl_abort(t.id).await;
        t.abort_unless_aborted(database);
        t.owner.release();
        return send_rolled_back_notice(stream, t.ran).await;
    }
    if let Err((code, message)) = commit_block(database, state, t).await {
        state.statement_failed = false;
        send_error_response(stream, code, &message).await?;
    }
    Ok(())
}

/// `PREPARE TRANSACTION 'gid'`, `COMMIT PREPARED 'gid'`, `ROLLBACK PREPARED
/// 'gid'` (`core::database::prepared`); `None` for any other statement.
#[cfg(feature = "sharding_2pc")]
async fn two_phase<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    stmt: &str,
) -> io::Result<Option<bool>>
where
    S: AsyncWrite + Unpin,
{
    let t = stmt.trim().trim_end_matches(';').trim();
    let up = t.to_ascii_uppercase();
    let words: Vec<&str> = up.split_whitespace().collect();
    let kind = match words.as_slice() {
        ["PREPARE", "TRANSACTION", ..] => 0,
        ["COMMIT", "PREPARED", ..] => 1,
        ["ROLLBACK", "PREPARED", ..] => 2,
        _ => return Ok(None),
    };
    let gid = match (t.find('\''), t.rfind('\'')) {
        (Some(a), Some(b)) if b > a => t[a + 1..b].replace("''", "'"),
        _ => {
            fail_statement(state, stream, "42601", "the transaction identifier is a string literal").await?;
            return Ok(Some(true));
        }
    };
    // `PREPARE TRANSACTION 'gid' OR COMMIT READ ONLY`, a gateway's: a part
    // that changed nothing and holds no row lock has nothing to prepare, so
    // it ends here and now, and is left out of the second phase.
    let or_commit_read_only =
        kind == 0 && t.rfind('\'').is_some_and(|q| t[q + 1..].split_whitespace().map(str::to_ascii_uppercase).eq(["OR", "COMMIT", "READ", "ONLY"]));
    let fail = |e: String| {
        let code = e.get(..5).filter(|c| c.bytes().all(|b| b.is_ascii_alphanumeric()) && e.as_bytes().get(5) == Some(&b':'));
        (code.map(str::to_string).unwrap_or_else(|| "XX000".to_string()), e.splitn(2, ": ").last().unwrap_or(&e).to_string())
    };
    if kind == 0 {
        let Some(tx) = state.transaction.as_ref() else {
            fail_statement(state, stream, "25P01", "PREPARE TRANSACTION can only be used in transaction blocks").await?;
            return Ok(Some(true));
        };
        if !database.block_drops_pending(tx.id).is_empty() {
            fail_statement(state, stream, "0A000", "cannot PREPARE a transaction that has dropped tables").await?;
            return Ok(Some(true));
        }
        let mut t = state.transaction.take().expect("checked above");
        state.end_block_settings(&t);
        let notifies = std::mem::take(&mut t.notifies);
        if t.failed {
            database.block_ddl_abort(t.id).await;
            t.abort_unless_aborted(database);
            t.owner.release();
            send_command_complete(stream, "ROLLBACK").await?;
            return Ok(Some(true));
        }
        // A part that only read: committed as a read-only block is, with no
        // disk write, and answered so (`or_commit_read_only`). One that
        // holds a row lock (SELECT … FOR UPDATE) keeps it to the outcome,
        // and one with notifications keeps those: both are prepared.
        if or_commit_read_only
            && notifies.is_empty()
            && !database.transactions.wrote_family(t.id)
            && !database.row_locks.txn_holds_rows(t.id)
        {
            match commit_block(database, state, t).await {
                Ok(()) => send_command_complete(stream, "COMMIT READ ONLY").await?,
                Err((code, message)) => send_error_response(stream, code, &message).await?,
            }
            return Ok(Some(true));
        }
        // The block's notifications wait for its outcome: sent by COMMIT
        // PREPARED, dropped by ROLLBACK PREPARED. (PostgreSQL refuses a
        // NOTIFY in a prepared transaction; a gateway prepares every
        // transaction that reached two shards, so here it is kept.) Written
        // down before the prepare, so a part still prepared across a
        // restart keeps them.
        if !notifies.is_empty()
            && let Err(e) = prepared_notes::save(database, &gid, state.backend_pid, &notifies)
        {
            database.block_ddl_abort(t.id).await;
            database.abort_transaction(t.id);
            t.owner.release();
            send_error_response(stream, "58030", &format!("the transaction's notifications could not be kept for its outcome: {e}")).await?;
            return Ok(Some(true));
        }
        if let Err(e) = database.prepare_transaction(t.id, &gid) {
            prepared_notes::take(database, &gid);
            database.block_ddl_abort(t.id).await;
            database.abort_transaction(t.id);
            t.owner.release();
            let (code, msg) = fail(e);
            send_error_response(stream, &code, &msg).await?;
            return Ok(Some(true));
        }
        database.block_ddl_commit(t.id).await;
        t.owner.release();
        send_command_complete(stream, "PREPARE TRANSACTION").await?;
        return Ok(Some(true));
    }
    if state.transaction.is_some() {
        let verb = if kind == 1 { "COMMIT PREPARED" } else { "ROLLBACK PREPARED" };
        fail_statement(state, stream, "25001", &format!("{verb} cannot run inside a transaction block")).await?;
        return Ok(Some(true));
    }
    match database.finish_prepared(&gid, kind == 1) {
        Ok(()) => {
            let held = prepared_notes::take(database, &gid);
            if kind == 1
                && let Some((pid, notes)) = held
            {
                for (channel, payload) in &notes {
                    notify::publish(database.id, pid, channel, payload);
                }
            }
            send_command_complete(stream, if kind == 1 { "COMMIT PREPARED" } else { "ROLLBACK PREPARED" }).await?
        }
        Err(e) => {
            let (code, msg) = fail(e);
            fail_statement(state, stream, &code, &msg).await?;
        }
    }
    Ok(Some(true))
}

/// The notifications of prepared transactions, by global id: in memory, and
/// in a synced file under the database's directory
/// (`prepared_notifies/<hex gid>`), so a transaction still prepared when the
/// server restarts sends them at its COMMIT PREPARED.
#[cfg(feature = "sharding_2pc")]
pub(crate) mod prepared_notes {
    use std::collections::HashMap;
    use std::io::Write;
    use std::path::PathBuf;

    use crate::core::database::Database;

    type Notes = Vec<(String, String)>;

    fn held() -> &'static std::sync::Mutex<HashMap<String, (i32, Notes)>> {
        static HELD: std::sync::OnceLock<std::sync::Mutex<HashMap<String, (i32, Notes)>>> = std::sync::OnceLock::new();
        HELD.get_or_init(Default::default)
    }

    fn dir(database: &Database) -> Option<PathBuf> {
        database.location.as_ref().map(|l| PathBuf::from(l).join("prepared_notifies"))
    }

    fn file(database: &Database, gid: &str) -> Option<PathBuf> {
        let name: String = gid.bytes().map(|b| format!("{b:02x}")).collect();
        dir(database).map(|d| d.join(name))
    }

    /// Keeps `notes` for `gid`: in memory, and synced to disk where the
    /// database has a directory.
    pub fn save(database: &Database, gid: &str, pid: i32, notes: &[(String, String)]) -> std::io::Result<()> {
        if let Some(path) = file(database, gid) {
            let dir = path.parent().expect("a file in a directory");
            std::fs::create_dir_all(dir)?;
            let mut body = Vec::new();
            body.extend_from_slice(&pid.to_le_bytes());
            for (c, p) in notes {
                for part in [c, p] {
                    body.extend_from_slice(&(part.len() as u32).to_le_bytes());
                    body.extend_from_slice(part.as_bytes());
                }
            }
            let tmp = path.with_extension("tmp");
            let mut f = std::fs::File::create(&tmp)?;
            f.write_all(&body)?;
            f.sync_all()?;
            std::fs::rename(&tmp, &path)?;
            std::fs::File::open(dir)?.sync_all()?;
        }
        held().lock().unwrap_or_else(|e| e.into_inner()).insert(gid.to_string(), (pid, notes.to_vec()));
        Ok(())
    }

    /// The notes kept for `gid` (from memory, or from disk after a
    /// restart), forgotten in both.
    pub fn take(database: &Database, gid: &str) -> Option<(i32, Notes)> {
        let mem = held().lock().unwrap_or_else(|e| e.into_inner()).remove(gid);
        let path = file(database, gid);
        let disk = path.as_ref().and_then(|p| std::fs::read(p).ok()).and_then(|b| decode(&b));
        if let Some(p) = path {
            let _ = std::fs::remove_file(p);
        }
        mem.or(disk)
    }

    fn decode(b: &[u8]) -> Option<(i32, Notes)> {
        let pid = i32::from_le_bytes(b.get(..4)?.try_into().ok()?);
        let mut at = 4;
        let mut part = || -> Option<String> {
            let n = u32::from_le_bytes(b.get(at..at + 4)?.try_into().ok()?) as usize;
            let s = String::from_utf8(b.get(at + 4..at + 4 + n)?.to_vec()).ok()?;
            at += 4 + n;
            Some(s)
        };
        let mut notes = Vec::new();
        while let Some(c) = part() {
            notes.push((c, part()?));
        }
        Some((pid, notes))
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[tokio::test]
        async fn notes_outlive_a_restart_and_go_at_the_outcome() {
            let dir = tempfile::tempdir().unwrap();
            let db = Database::new_named(&dir.path().to_string_lossy(), false, "n").await;
            let notes = vec![("jobs".to_string(), "it's done".to_string()), ("audit".to_string(), String::new())];
            save(&db, "rdb2pc:gw:1", 77, &notes).unwrap();
            // A restart: memory gone, the file left.
            held().lock().unwrap().clear();
            assert_eq!(take(&db, "rdb2pc:gw:1"), Some((77, notes)));
            // Taken once: the outcome sends them once.
            assert_eq!(take(&db, "rdb2pc:gw:1"), None);
            assert!(std::fs::read_dir(dir.path().join("prepared_notifies")).unwrap().next().is_none());
            drop(db);
            crate::core::wal::remove_for(&dir.path().to_string_lossy());
        }
    }
}

/// Returns `Ok(true)` when the statement was transaction control.
async fn handle_transaction_control<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    stmt: &str,
) -> io::Result<bool>
where
    S: AsyncWrite + Unpin,
{
    // Two-phase commit, a shard's half (sharding-plan.md B5).
    #[cfg(feature = "sharding_2pc")]
    if let Some(answered) = two_phase(database, state, stream, stmt).await? {
        return Ok(answered);
    }
    // Every form below opens with one of these words, so any other statement
    // is not transaction control, decided before the lowercased, re-spaced
    // copy every statement used to pay for. It is also what keeps a statement
    // that merely ends `… AND chain` (a column named `chain`) from being
    // refused below as a misplaced `AND CHAIN`.
    let first = stmt.trim_start().split(|c: char| !c.is_ascii_alphabetic()).next().unwrap_or("");
    if !["begin", "start", "commit", "end", "rollback", "abort", "set", "savepoint", "release"]
        .iter()
        .any(|w| first.eq_ignore_ascii_case(w))
    {
        return Ok(false);
    }
    let lower = stmt
        .trim()
        .trim_end_matches(';')
        .trim()
        .to_ascii_lowercase();
    let lower = lower.split_whitespace().collect::<Vec<_>>().join(" ");

    // `BEGIN [WORK|TRANSACTION] [modes]` / `START TRANSACTION [modes]`.
    let begin_modes = [
        "begin transaction",
        "begin work",
        "begin",
        "start transaction",
    ]
    .iter()
    .find_map(|prefix| {
        let rest = lower.strip_prefix(prefix)?;
        (rest.is_empty() || rest.starts_with(' ')).then(|| rest.trim().to_string())
    });

    // `COMMIT`/`ROLLBACK [WORK|TRANSACTION] [AND [NO] CHAIN]`: the block is
    // closed and, with `AND CHAIN`, a new one opened with the same
    // characteristics before the client is answered.
    let (lower, chain) = match lower.strip_suffix(" and chain") {
        Some(head) => (head.to_string(), true),
        None => match lower.strip_suffix(" and no chain") {
            Some(head) => (head.to_string(), false),
            None => (lower, false),
        },
    };
    let is_commit = lower == "commit"
        || lower == "commit work"
        || lower == "commit transaction"
        || lower == "end"
        || lower == "end work"
        || lower == "end transaction";
    let is_rollback = lower == "rollback"
        || lower == "rollback work"
        || lower == "rollback transaction"
        || lower == "abort";
    if chain && !is_commit && !is_rollback {
        send_error_response(
            stream,
            "42601",
            "AND CHAIN is only valid on COMMIT or ROLLBACK",
        )
        .await?;
        return Ok(true);
    }

    if let Some(modes) = begin_modes {
        let modes = match TransactionModes::parse(&modes) {
            Ok(m) => m,
            Err(e) => {
                send_error_response(stream, "42601", &format!("syntax error in BEGIN: {}", e))
                    .await?;
                return Ok(true);
            }
        };
        if let Some(t) = state.transaction.as_mut().filter(|t| t.implicit) {
            // A batch's implicit block becomes the explicit one this opens, as
            // in PostgreSQL: what the batch ran so far is the block's, and it
            // ends at COMMIT or ROLLBACK, not at the Sync. The characteristics
            // named here apply to it.
            // A level the batch's statements already ran under is fixed, as
            // for `SET TRANSACTION` (PostgreSQL refuses `SELECT 1; BEGIN
            // ISOLATION LEVEL REPEATABLE READ` the same way).
            if let Some(why) = modes.level.and_then(|level| isolation_change_refusal(t, level)) {
                fail_statement(state, stream, "25001", why).await?;
                return Ok(true);
            }
            t.implicit = false;
            if let Some(read_only) = modes.read_only {
                t.read_only = read_only;
            }
            if let Some(level) = modes.level.filter(|level| *level != t.level) {
                t.level = level;
                fix_snapshot(database, t.id, level);
            }
        } else if state.transaction.is_some() {
            // PostgreSQL warns and carries on rather than failing: nesting is
            // not supported, but neither is losing the block already open.
            send_notice(
                stream,
                "25001",
                "there is already a transaction in progress",
            )
            .await?;
        } else {
            // Characteristics named on the BEGIN itself, else whatever the
            // session was set to, else the defaults.
            open_block(
                database,
                state,
                modes.level.unwrap_or(state.default_isolation),
                modes.read_only.unwrap_or(state.default_read_only),
            );
        }
        send_command_complete(stream, "BEGIN").await?;
        return Ok(true);
    }

    // The characteristics a chained block inherits.
    let chain_into = chain
        .then(|| state.transaction.as_ref().map(|t| (t.level, t.read_only)))
        .flatten();

    if is_commit {
        match state.transaction.take() {
            None => {
                send_notice(stream, "25P01", "there is no transaction in progress").await?;
                send_command_complete(stream, "COMMIT").await?;
            }
            Some(t) if t.failed => {
                state.end_block_settings(&t);
                // A block that failed cannot commit. PostgreSQL reports the
                // rollback rather than pretending the work landed.
                //
                // The aborted outcome only has to reach disk if the block wrote
                // something for it to disown; a block that only read leaves
                // nothing behind for a restart to misread. A block its error
                // already aborted (R3) has nothing left to abort.
                database.block_ddl_abort(t.id).await;
                t.abort_unless_aborted(database);
                t.owner.release();
                send_command_complete(stream, "ROLLBACK").await?;
            }
            Some(t) => {
                state.end_block_settings(&t);
                if let Err((code, message)) = commit_block(database, state, t).await {
                    send_error_response(stream, code, &message).await?;
                    state.transaction = None;
                    state.statement_failed = false;
                    return Ok(true);
                }
                if let Some((level, read_only)) = chain_into {
                    open_block(database, state, level, read_only);
                }
                send_command_complete(stream, "COMMIT").await?;
            }
        }
        return Ok(true);
    }

    // `SET TRANSACTION ISOLATION LEVEL ...` applies to the open block;
    // `SET SESSION CHARACTERISTICS AS TRANSACTION ...` sets what later blocks
    // inherit. Both used to fall through to the blanket `SET` no-op, so asking
    // for a stricter level silently got the default.
    let session_modes = lower
        .strip_prefix("set session characteristics as transaction")
        .map(|rest| (true, rest.trim()));
    let transaction_modes = lower
        .strip_prefix("set transaction")
        .filter(|rest| rest.is_empty() || rest.starts_with(' '))
        .map(|rest| (false, rest.trim()));
    // A block its error aborted (R3) accepts nothing but its end: a
    // savepoint taken there would hang off an aborted transaction, and
    // `ROLLBACK TO` it would revive the block over writes nobody can see; a
    // `SET TRANSACTION` would pin a snapshot for an id already retired.
    let block_aborted = state.transaction.as_ref().is_some_and(|t| t.aborted);
    let opens_or_changes = transaction_modes.is_some()
        || strip_keyword(&lower, "savepoint").is_some()
        || strip_keyword(&lower, "release savepoint").is_some()
        || strip_keyword(&lower, "release").is_some();
    if block_aborted && opens_or_changes {
        send_error_response(
            stream,
            "25P02",
            "current transaction is aborted, commands ignored until end of transaction block",
        )
        .await?;
        return Ok(true);
    }
    if let Some((for_session, rest)) = session_modes.or(transaction_modes) {
        let modes = match TransactionModes::parse(rest) {
            Ok(m) => m,
            Err(e) => {
                send_error_response(
                    stream,
                    "42601",
                    &format!("syntax error in SET TRANSACTION: {}", e),
                )
                .await?;
                return Ok(true);
            }
        };
        if for_session {
            if let Some(level) = modes.level {
                state.default_isolation = level;
            }
            if let Some(read_only) = modes.read_only {
                state.default_read_only = read_only;
            }
        } else {
            match state.transaction.as_mut() {
                Some(t) => {
                    if let Some(level) = modes.level {
                        // PostgreSQL refuses this once the transaction has done
                        // any work, because its snapshot may already be fixed.
                        // Here the same applies for the same reason.
                        // An error, as PostgreSQL's is: the block fails with it.
                        if let Some(why) = isolation_change_refusal(t, level) {
                            fail_statement(state, stream, "25001", why).await?;
                            return Ok(true);
                        }
                        t.level = level;
                        fix_snapshot(database, t.id, level);
                    }
                    if let Some(read_only) = modes.read_only {
                        t.read_only = read_only;
                    }
                }
                // Outside a block it has no transaction to apply to, and
                // PostgreSQL warns and changes nothing. It used to set the
                // session's default instead, so every later `BEGIN` ran at a
                // level the session never asked for (`SET SESSION
                // CHARACTERISTICS` and `default_transaction_isolation` are
                // what set that).
                None => {
                    send_notice(stream, "25P01", "SET TRANSACTION can only be used in transaction blocks")
                        .await?;
                }
            }
        }
        send_command_complete(stream, "SET").await?;
        return Ok(true);
    }

    // `SET CONSTRAINTS {ALL | name, ...} {DEFERRED | IMMEDIATE}`: when the
    // open block checks its deferrable foreign keys (`deferred_constraints`).
    // IMMEDIATE checks what was put off for those keys now, as PostgreSQL does.
    if let Some(rest) = strip_keyword(&lower, "set constraints") {
        let Some((names, deferred)) = set_constraints_args(rest) else {
            send_error_response(stream, "42601", "syntax error in SET CONSTRAINTS").await?;
            return Ok(true);
        };
        if block_aborted {
            send_error_response(
                stream,
                "25P02",
                "current transaction is aborted, commands ignored until end of transaction block",
            )
            .await?;
            return Ok(true);
        }
        let in_block = state.transaction.as_ref().map(|t| t.id);
        if in_block.is_none() {
            send_notice(stream, "25P01", "SET CONSTRAINTS can only be used in transaction blocks").await?;
        }
        // Each name checked first, in a block or not (PostgreSQL's order):
        // one that is not a deferrable key fails the statement.
        if let Some(names) = names.as_deref()
            && let Err((code, message)) = crate::core::rql::deferred_constraints::check_named(database, names)
        {
            fail_statement(state, stream, code, &message).await?;
            return Ok(true);
        }
        let Some(tx) = in_block else {
            send_command_complete(stream, "SET CONSTRAINTS").await?;
            return Ok(true);
        };
        let now = crate::core::rql::deferred_constraints::set_constraints(database, tx, names.as_deref(), deferred)
            .unwrap_or_default();
        if !now.is_empty() {
            if let Err(message) = crate::core::rql::deferred_constraints::validate_all(database, tx, &now).await {
                let code = match sqlstate_for(&message) {
                    "XX000" => "23503",
                    code => code,
                };
                fail_statement(state, stream, code, &message).await?;
                return Ok(true);
            }
        }
        send_command_complete(stream, "SET CONSTRAINTS").await?;
        return Ok(true);
    }

    // ---- savepoints ----------------------------------------------------
    //
    // A savepoint is a sub-transaction: writes after it carry an id of their
    // own, so `ROLLBACK TO` can discard them while the block carries on. sea-orm
    // and every ORM that offers nested transactions builds them out of these.
    if let Some(rest) = strip_keyword(&lower, "savepoint") {
        let Some(name) = savepoint_name(rest) else {
            send_error_response(stream, "42601", "SAVEPOINT requires a name").await?;
            return Ok(true);
        };
        // In a failed block only ROLLBACK, ROLLBACK TO and COMMIT are
        // answered, as in PostgreSQL (25P02). Run here, a RELEASE merged away
        // the savepoint a ROLLBACK TO would have revived the block from.
        if state.transaction.as_ref().is_some_and(|t| t.failed) {
            send_error_response(
                stream,
                "25P02",
                "current transaction is aborted, commands ignored until end of transaction block",
            )
            .await?;
            return Ok(true);
        }
        // Read before the borrow below, which takes `state` mutably.
        let established_with = state.synchronous_commit;
        match state.transaction.as_mut() {
            None => {
                // PostgreSQL refuses rather than opening a block implicitly: a
                // savepoint with nothing to roll back to is a mistake worth
                // reporting.
                send_error_response(
                    stream,
                    "25P01",
                    "SAVEPOINT can only be used in transaction blocks",
                )
                .await?;
            }
            Some(t) => {
                let parent = t.savepoints.last().map(|sp| sp.id).unwrap_or(t.id);
                let id = database.transactions.begin_savepoint(parent);
                // A repeated name shadows the older rather than replacing it, so
                // rolling back to it leaves the older one standing. Same as
                // PostgreSQL.
                t.savepoints.push(Savepoint {
                    name,
                    id,
                    synchronous_commit: established_with,
                    ddl_steps: database.block_ddl_len(t.id),
                });
                send_command_complete(stream, "SAVEPOINT").await?;
            }
        }
        return Ok(true);
    }

    if let Some(rest) = strip_keyword(&lower, "rollback to savepoint")
        .or_else(|| strip_keyword(&lower, "rollback to"))
    {
        let Some(name) = savepoint_name(rest) else {
            fail_statement(state, stream, "42601", "ROLLBACK TO requires a savepoint name").await?;
            return Ok(true);
        };
        // An unknown savepoint fails the block, as in PostgreSQL: answered
        // with 3B001 and nothing more, the block went on, and a client that
        // had lost track of its savepoints committed writes it meant to undo.
        if state.transaction.as_ref().is_some_and(|t| !t.savepoints.iter().any(|sp| sp.name == name)) {
            fail_statement(state, stream, "3B001", &format!("savepoint \"{}\" does not exist", name)).await?;
            return Ok(true);
        }
        // Set inside the borrow below and applied after it, since restoring it
        // writes to `state` while the block is still borrowed from it.
        let mut restore_sync: Option<Option<bool>> = None;
        match state.transaction.as_mut() {
            None => {
                send_error_response(stream, "25P01", "ROLLBACK TO SAVEPOINT can only be used in transaction blocks").await?;
            }
            Some(t) => {
                // Innermost match wins, so a shadowed name resolves to the
                // savepoint that shadowed it.
                match t.savepoints.iter().rposition(|sp| sp.name == name) {
                    None => {
                        send_error_response(
                            stream,
                            "3B001",
                            &format!("savepoint \"{}\" does not exist", name),
                        )
                        .await?;
                    }
                    Some(index) => {
                        // DDL since the savepoint first, under the locks the
                        // block still holds, as a ROLLBACK undoes it. One
                        // that cannot be undone leaves the block failed
                        // rather than let it commit over the change.
                        let ddl_steps = t.savepoints[index].ddl_steps;
                        if let Err(e) = database.block_ddl_rollback_to(t.id, ddl_steps).await {
                            t.failed = true;
                            send_error_response(stream, "XX000", &e).await?;
                            return Ok(true);
                        }
                        // Everything after it goes, and so does its own work —
                        // including a `SET LOCAL` made after it. Captured here
                        // and applied once the borrow of `state` ends.
                        restore_sync = Some(t.savepoints[index].synchronous_commit);
                        let target = t.savepoints[index].id;
                        database.transactions.rollback_savepoint(target);
                        t.savepoints.truncate(index);

                        let parent = t.savepoints.last().map(|sp| sp.id).unwrap_or(t.id);
                        let fresh = database.transactions.begin_savepoint(parent);
                        t.savepoints.push(Savepoint {
                            name,
                            id: fresh,
                            // Re-established at the value just restored.
                            synchronous_commit: restore_sync.flatten(),
                            ddl_steps,
                        });

                        // The block is usable again: rolling back to a savepoint
                        // is how an application recovers from a failed statement
                        // without losing the whole transaction.
                        t.failed = false;
                        send_command_complete(stream, "ROLLBACK").await?;
                    }
                }
            }
        }
        if let Some(value) = restore_sync {
            state.synchronous_commit = value;
        }
        return Ok(true);
    }

    if let Some(rest) =
        strip_keyword(&lower, "release savepoint").or_else(|| strip_keyword(&lower, "release"))
    {
        let Some(name) = savepoint_name(rest) else {
            fail_statement(state, stream, "42601", "RELEASE requires a savepoint name").await?;
            return Ok(true);
        };
        // In a failed block only ROLLBACK, ROLLBACK TO and COMMIT are
        // answered, as in PostgreSQL (25P02). Run here, a RELEASE merged away
        // the savepoint a ROLLBACK TO would have revived the block from.
        if state.transaction.as_ref().is_some_and(|t| t.failed) {
            send_error_response(
                stream,
                "25P02",
                "current transaction is aborted, commands ignored until end of transaction block",
            )
            .await?;
            return Ok(true);
        }
        // As `ROLLBACK TO`: an unknown savepoint fails the block.
        if state.transaction.as_ref().is_some_and(|t| !t.savepoints.iter().any(|sp| sp.name == name)) {
            fail_statement(state, stream, "3B001", &format!("savepoint \"{}\" does not exist", name)).await?;
            return Ok(true);
        }
        match state.transaction.as_mut() {
            None => {
                send_error_response(stream, "25P01", "RELEASE SAVEPOINT can only be used in transaction blocks").await?;
            }
            Some(t) => match t.savepoints.iter().rposition(|sp| sp.name == name) {
                None => {
                    send_error_response(
                        stream,
                        "3B001",
                        &format!("savepoint \"{}\" does not exist", name),
                    )
                    .await?;
                }
                Some(index) => {
                    // Merged into what is below: the writes stand, they simply
                    // can no longer be rolled back on their own.
                    for sp in t.savepoints.drain(index..) {
                        database.transactions.release_savepoint(sp.id);
                    }
                    send_command_complete(stream, "RELEASE").await?;
                }
            },
        }
        return Ok(true);
    }

    if is_rollback {
        match state.transaction.take() {
            None => {
                send_notice(stream, "25P01", "there is no transaction in progress").await?;
            }
            Some(t) => {
                state.end_block_settings(&t);
                // The versions this transaction wrote stay on disk; marking it
                // aborted is what makes them invisible, and reclamation removes
                // them once no snapshot can reach them.
                //
                // A block that wrote nothing has no versions to make invisible,
                // so its aborted record does not have to reach disk either. A
                // block its error already aborted (R3): a no-op.
                database.block_ddl_abort(t.id).await;
                t.abort_unless_aborted(database);
                t.owner.release();
            }
        }
        if let Some((level, read_only)) = chain_into {
            open_block(database, state, level, read_only);
        }
        send_command_complete(stream, "ROLLBACK").await?;
        return Ok(true);
    }

    Ok(false)
}

/// Makes the outcomes durable, reporting rather than swallowing a failure.
///
/// A commit that is not durable is not a commit: the rows survive through the
/// log, but the record of whether they count would not, and they would come
/// back after a restart as debris.
fn flush_outcomes(database: &Arc<Database>) {
    if let Err(e) = database.transactions.flush() {
        log::error!("Could not make the transaction outcome durable: {}", e);
    }
}

/// Recognises `SET <key> = <value>` and `RESET <key>`, in the spellings clients
/// actually send.
///
/// `None` when the statement is about something else, `Some(None)` for a reset
/// or an explicit `DEFAULT`, and `Some(Some(value))` otherwise.
///
/// `SET LOCAL` is accepted and treated as `SET SESSION`. Honouring the
/// difference would mean unwinding the value at the end of every block, and a
/// session that asked for weaker durability inside one and then kept it is a
/// smaller surprise than one that silently ends up stronger than it asked for.
/// Whether a `SET` names `LOCAL`, so it applies to the open block rather than
/// the session.
///
/// [`strip_setting`] deliberately accepts `SESSION` and `LOCAL` alike, because
/// which one was written does not change how the *value* parses. It does change
/// how long the value lives, which is what this answers.
fn is_set_local(lower: &str) -> bool {
    lower
        .trim()
        .strip_prefix("set ")
        .is_some_and(|rest| rest.trim_start().starts_with("local "))
}

/// `statement_timeout`'s value, in milliseconds.
///
/// PostgreSQL takes a bare number as milliseconds, or a number with a unit.
/// `DEFAULT` and `0` both mean no limit, which is stored as zero rather than
/// as absence so that `SHOW` can tell "set to nothing" from "never set".
fn parse_statement_timeout(value: &str) -> Option<u64> {
    let v = value.trim().trim_matches('\'').trim_matches('"').trim();
    if v.eq_ignore_ascii_case("default") {
        return Some(0);
    }
    // A value that is all digits has no unit; `find` returning `None` is that
    // case, not a failure.
    let digits_end = v.find(|c: char| !c.is_ascii_digit()).unwrap_or(v.len());
    if digits_end == 0 {
        return None;
    }
    let (number, unit) = (&v[..digits_end], v[digits_end..].trim());
    let n: u64 = number.parse().ok()?;
    let multiplier = match unit.to_ascii_lowercase().as_str() {
        "" | "ms" => 1,
        "s" => 1_000,
        "min" => 60_000,
        "h" => 3_600_000,
        "d" => 86_400_000,
        _ => return None,
    };
    n.checked_mul(multiplier)
}

/// A memory setting as PostgreSQL writes one (`work_mem`): `256MB`, `1GB`,
/// `512kB`, or a bare number of kilobytes; quoted or not. Bytes.
fn parse_memory_setting(value: &str) -> Option<u64> {
    let v = value.trim().trim_matches('\'').trim();
    if !v.is_empty() && v.bytes().all(|b| b.is_ascii_digit()) {
        return v.parse::<u64>().ok()?.checked_mul(1024);
    }
    crate::core::write_floor::parse_size(v)
}

/// Bytes in the largest unit that divides them, as PostgreSQL shows a
/// memory setting (`256MB`); `0` for none.
fn format_memory_setting(bytes: u64) -> String {
    if bytes == 0 {
        return "0".to_string();
    }
    for (shift, unit) in [(40, "TB"), (30, "GB"), (20, "MB"), (10, "kB")] {
        if bytes % (1u64 << shift) == 0 {
            return format!("{}{unit}", bytes >> shift);
        }
    }
    format!("{bytes}B")
}

fn strip_setting(lower: &str, key: &str) -> Option<Option<String>> {
    let s = lower.trim().trim_end_matches(';').trim();

    if let Some(rest) = s.strip_prefix("reset ") {
        return (rest.trim() == key).then_some(None);
    }

    let rest = s.strip_prefix("set ")?;
    let rest = rest
        .strip_prefix("session ")
        .or_else(|| rest.strip_prefix("local "))
        .unwrap_or(rest);
    let rest = rest.strip_prefix(key)?;

    // `= value`, `to value`, or nothing we recognise. The last case matters:
    // without it a different key that merely starts with this one's name —
    // `synchronous_commit_timeout`, say — would be swallowed here.
    let mut value = rest.trim();
    if let Some(r) = value.strip_prefix('=') {
        value = r.trim();
    } else if let Some(r) = value.strip_prefix("to ") {
        value = r.trim();
    } else if !value.is_empty() {
        return None;
    }

    if value.is_empty() {
        return None;
    }
    if value == "default" {
        return Some(None);
    }
    Some(Some(value.to_string()))
}

/// `SELECT set_config('name', 'value', is_local)` as the whole statement:
/// the name, the value and whether it is local. `None` for anything else,
/// which the engine reports.
fn set_config_call(stmt: &str) -> Option<(String, String, bool)> {
    let s = stmt.trim().trim_end_matches(';').trim();
    let rest = s.get(..6).filter(|w| w.eq_ignore_ascii_case("SELECT")).map(|_| s[6..].trim_start())?;
    let rest = rest.get(..10).filter(|w| w.eq_ignore_ascii_case("set_config")).map(|_| rest[10..].trim_start())?;
    if !rest.starts_with('(') || crate::core::sql_scan::matching_close(rest, 0)? != rest.len() - 1 {
        return None;
    }
    let args = crate::core::sql_scan::split_top_level(&rest[1..rest.len() - 1], b',');
    let [name, value, local] = args.as_slice() else { return None };
    let text = |arg: &str| {
        let arg = arg.trim();
        let inner = arg.strip_prefix('\'')?.strip_suffix('\'')?;
        (!inner.replace("''", "").contains('\'')).then(|| inner.replace("''", "'"))
    };
    let name = text(name)?;
    if !is_plain_setting_name(&name.to_ascii_lowercase()) {
        return None;
    }
    let local = match local.trim().to_ascii_lowercase().as_str() {
        "true" | "'t'" | "'true'" => true,
        "false" | "'f'" | "'false'" => false,
        _ => return None,
    };
    Some((name, text(value)?, local))
}

/// Runs a `PREPARE`, `EXECUTE` or `DEALLOCATE` (`sql_prepare`).
async fn run_sql_prepare<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    parsed: Result<sql_prepare::SqlPrepare, String>,
    result_formats: &[i16],
    omit_description: bool,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    use sql_prepare::SqlPrepare;
    let parsed = match parsed {
        Ok(p) => p,
        Err(e) => return fail_statement(state, stream, "42601", &e).await,
    };
    match parsed {
        SqlPrepare::Prepare { name, types, body } => {
            if state.sql_prepared.contains_key(&name) {
                return fail_statement(state, stream, "42P05", &format!("prepared statement \"{name}\" already exists")).await;
            }
            state.sql_prepared.insert(name, sql_prepare::Prepared { types, body });
            send_command_complete(stream, "PREPARE").await
        }
        SqlPrepare::Deallocate { name: None } => {
            state.sql_prepared.clear();
            send_command_complete(stream, "DEALLOCATE ALL").await
        }
        SqlPrepare::Deallocate { name: Some(name) } => {
            if state.sql_prepared.remove(&name).is_none() {
                return fail_statement(state, stream, "26000", &format!("prepared statement \"{name}\" does not exist")).await;
            }
            send_command_complete(stream, "DEALLOCATE").await
        }
        SqlPrepare::Execute { name, args } => {
            let Some(prepared) = state.sql_prepared.get(&name).cloned() else {
                return fail_statement(state, stream, "26000", &format!("prepared statement \"{name}\" does not exist")).await;
            };
            let text = match sql_prepare::bind(&name, &prepared, &args) {
                Ok(text) => text,
                Err((code, message)) => return fail_statement(state, stream, code, &message).await,
            };
            let ran = Box::pin(execute_single_statement(database, state, stream, &text, result_formats, omit_description)).await;
            // A prepared schema change is the branch log's as its bound text.
            if ran.is_ok() && !state.statement_failed && schema_verb(&text) {
                state.branch_ddl.push(text);
            }
            ran
        }
    }
}

/// The first of `dropped` that `stmt` names as a relation (after FROM, JOIN,
/// INTO, UPDATE or TABLE, a schema qualifier aside, outside quoted text), or
/// `None`. A DROP of it again is left to the drop's own check.
/// `stmt` with each `to_regclass('name')` naming one of `dropped` as NULL;
/// `None` when it has none.
fn to_regclass_of_dropped(stmt: &str, dropped: &[String]) -> Option<String> {
    let lower = stmt.to_ascii_lowercase();
    if !lower.contains("to_regclass") {
        return None;
    }
    let bytes = stmt.as_bytes();
    let mut out = String::with_capacity(stmt.len());
    let mut copied = 0;
    let mut from = 0;
    while let Some(at) = lower[from..].find("to_regclass").map(|k| k + from) {
        from = at + "to_regclass".len();
        if at > 0 && (bytes[at - 1].is_ascii_alphanumeric() || bytes[at - 1] == b'_') {
            continue;
        }
        let open = from + (stmt[from..].len() - stmt[from..].trim_start().len());
        if bytes.get(open) != Some(&b'(') {
            continue;
        }
        let Some(close) = crate::core::rql::expr::matching_paren(stmt, open) else { continue };
        let inner = stmt[open + 1..close].trim();
        let Some(text) = inner.strip_prefix('\'').and_then(|t| t.strip_suffix('\'')) else { continue };
        let text = text.replace("''", "'");
        let name = text.rsplit('.').next().unwrap_or(&text);
        let name = if name.starts_with('"') { name.trim_matches('"').to_string() } else { name.to_lowercase() };
        if dropped.iter().any(|d| d.eq_ignore_ascii_case(&name)) {
            out.push_str(&stmt[copied..at]);
            out.push_str("NULL");
            copied = close + 1;
            from = close + 1;
        }
    }
    if copied == 0 {
        return None;
    }
    out.push_str(&stmt[copied..]);
    Some(out)
}

fn names_a_dropped_relation(stmt: &str, dropped: &[String]) -> Option<String> {
    let head = stmt.split_whitespace().next().unwrap_or("");
    if head.eq_ignore_ascii_case("DROP") {
        return None;
    }
    let bytes = stmt.as_bytes();
    let word = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    let mut previous = String::new();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            i = crate::core::sql_scan::skip_quoted(bytes, i).unwrap_or(bytes.len()).max(i + 1);
            previous.clear();
            continue;
        }
        let quoted = bytes[i] == b'"';
        if !(word(bytes[i]) || quoted) {
            if !bytes[i].is_ascii_whitespace() && bytes[i] != b'.' {
                previous.clear();
            }
            i += 1;
            continue;
        }
        let (name, end) = if quoted {
            let end = crate::core::sql_scan::skip_quoted(bytes, i).unwrap_or(bytes.len());
            (stmt[i + 1..end.saturating_sub(1).max(i + 1)].to_string(), end)
        } else {
            let mut j = i;
            while j < bytes.len() && word(bytes[j]) {
                j += 1;
            }
            (stmt[i..j].to_ascii_lowercase(), j)
        };
        // `public.t`: the name after the dot is the relation.
        let qualified = bytes.get(end) == Some(&b'.');
        let relation_position = matches!(previous.as_str(), "from" | "join" | "into" | "update" | "table");
        if relation_position && !qualified && dropped.iter().any(|d| d.eq_ignore_ascii_case(&name)) {
            return Some(name);
        }
        if !qualified {
            previous = name.to_ascii_lowercase();
        }
        i = end.max(i + 1);
    }
    None
}

/// Whether `stmt` starts with a schema-changing verb (`CREATE`, `ALTER`,
/// `DROP`, `COMMENT`): what `branch_ddl` keeps, so a `DO` loop of writes
/// collects nothing. `branch::is_recorded_ddl` decides the rest.
pub(super) fn schema_verb(stmt: &str) -> bool {
    let verb = stmt.split_whitespace().next().unwrap_or("");
    ["CREATE", "ALTER", "DROP", "COMMENT"].iter().any(|v| verb.eq_ignore_ascii_case(v))
}

/// `sql` with this session's values in it (`session_values::rewrite`).
fn session_rewrite(
    state: &SessionState,
    sql: &str,
    acl: Option<&[crate::core::rql::privileges::AclRow]>,
    database: &Database,
) -> Result<Option<String>, (&'static str, String)> {
    let setting = |key: &str| show_parameter(state, key);
    session_values::rewrite(
        sql,
        &session_values::Session {
            user: &state.principal.name,
            session_user: state.session_user.as_ref().map_or(&state.principal.name, |s| &s.name),
            superuser: state.principal.may_administer(),
            acl,
            database: &state.database_name,
            backend_pid: state.backend_pid,
            xact: state.current_tx().map_or_else(|| database.transactions.next_id(), |tx| database.transactions.top_level(tx)),
            setting: &setting,
        },
    )
}

/// `SET [SESSION] ROLE r` → `Some(Some(r))`; `SET ROLE NONE` and `RESET
/// ROLE` → `Some(None)`; anything else `None`. `SET LOCAL ROLE` is not this
/// (it is refused as an unknown setting).
fn set_role_target(lower: &str, original: &str) -> Option<Option<String>> {
    let l = lower.trim().trim_end_matches(';').trim();
    if l == "reset role" {
        return Some(None);
    }
    let rest = l.strip_prefix("set session role ").or_else(|| l.strip_prefix("set role "))?;
    let rest = rest.trim();
    if rest == "none" {
        return Some(None);
    }
    // The original's case for a quoted name; a bare one folds.
    let raw = original.trim().trim_end_matches(';').trim();
    let raw = raw.get(raw.len().saturating_sub(rest.len())..).unwrap_or(rest).trim();
    Some(Some(if raw.starts_with('"') && raw.ends_with('"') && raw.len() > 1 {
        raw[1..raw.len() - 1].replace("\"\"", "\"")
    } else if raw.starts_with('\'') && raw.ends_with('\'') && raw.len() > 1 {
        raw[1..raw.len() - 1].to_string()
    } else {
        rest.to_string()
    }))
}

/// A `SET [SESSION | LOCAL] name {TO | =} value` or `RESET name` of a
/// parameter `SessionState::settings` keeps: whether it is `LOCAL`, the name
/// lowercased, and the value (`None` for `RESET` and `DEFAULT`). A quoted
/// value is unquoted and a bare word lowercased, as PostgreSQL reads them; a
/// list (`search_path = "$user", public`) is kept as written.
///
/// `None` for one whose value decides how this server reads and writes
/// values (`TimeZone`, `DateStyle`, …): `SHOW` reports those as they are,
/// whatever a `SET` asked for, rather than claim a behaviour nothing here
/// has. And for what is not this shape (`SET TIME ZONE …`, `SET ROLE …`).
fn plain_setting(stmt: &str) -> Option<(bool, String, Option<String>)> {
    let s = stmt.trim().trim_end_matches(';').trim();
    let lower = s.to_ascii_lowercase();
    let (local, rest_at) = if let Some(r) = lower.strip_prefix("reset ") {
        let key = r.trim();
        if key == "all" || !is_plain_setting_name(key) || !plain_setting_kept(key) {
            return None;
        }
        return Some((false, key.to_string(), None));
    } else if let Some(r) = lower.strip_prefix("set ") {
        let r_trim = r.trim_start();
        let base = s.len() - r_trim.len();
        if let Some(x) = r_trim.strip_prefix("local ") {
            (true, s.len() - x.trim_start().len())
        } else if let Some(x) = r_trim.strip_prefix("session ") {
            (false, s.len() - x.trim_start().len())
        } else {
            (false, base)
        }
    } else {
        return None;
    };
    let rest = &s[rest_at..];
    let name_len = rest
        .bytes()
        .take_while(|b| b.is_ascii_alphanumeric() || *b == b'_' || *b == b'.')
        .count();
    let key = rest[..name_len].to_ascii_lowercase();
    if !is_plain_setting_name(&key) || !plain_setting_kept(&key) {
        return None;
    }
    let after = rest[name_len..].trim_start();
    let value = if let Some(v) = after.strip_prefix('=') {
        v.trim()
    } else if after.len() >= 3 && after.as_bytes()[..3].eq_ignore_ascii_case(b"to ") {
        after[3..].trim()
    } else {
        return None;
    };
    if value.is_empty() {
        return None;
    }
    if value.eq_ignore_ascii_case("default") {
        return Some((local, key, None));
    }
    let single_quoted = value.len() >= 2
        && value.starts_with('\'')
        && value.ends_with('\'')
        && !value[1..value.len() - 1].replace("''", "").contains('\'');
    let value = if single_quoted {
        value[1..value.len() - 1].replace("''", "'")
    } else if value.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'.' || b == b'-') {
        value.to_ascii_lowercase()
    } else {
        value.to_string()
    };
    Some((local, key, Some(value)))
}

fn is_plain_setting_name(key: &str) -> bool {
    !key.is_empty()
        && key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'.')
        && !key.starts_with('.')
        && !key.ends_with('.')
}

/// Whether `SessionState::settings` keeps `key`: not one this server answers
/// from what it does (`show_parameter`'s fixed and session-backed ones).
fn plain_setting_kept(key: &str) -> bool {
    !matches!(
        key,
        "timezone"
            | "log_timezone"
            | "datestyle"
            | "intervalstyle"
            | "client_encoding"
            | "server_encoding"
            | "server_version"
            | "server_version_num"
            | "standard_conforming_strings"
            | "integer_datetimes"
            | "max_identifier_length"
            | "lc_collate"
            | "lc_ctype"
            | "is_superuser"
            | "session_authorization"
            | "role"
            | "transaction_isolation"
            | "transaction_read_only"
            | "default_transaction_isolation"
            | "default_transaction_read_only"
            | "synchronous_commit"
            | "wal_writer_delay"
            | "statement_timeout"
            | "lock_timeout"
            | "statement_memory"
            | "partition_trace"
            | "idle_in_transaction_session_timeout"
            | "idle_session_timeout"
            | "max_connections"
            | "authentication_timeout"
            | "extra_float_digits"
            | "bytea_output"
    ) && key != ShapeChangeMode::SETTING
}

/// Why the open block `t` may not change its level to `level` now, or
/// `None` when it may.
///
/// After a statement has run, never, as in PostgreSQL (25001, "must be
/// called before any query"): moving to REPEATABLE READ then pinned a
/// snapshot mid-block, so the block saw other sessions' commits until the
/// `SET` and none after. Before one, only REPEATABLE READ to READ COMMITTED
/// is refused, which PostgreSQL allows: the snapshot is pinned when the level
/// is set and nothing here unpins it.
fn isolation_change_refusal(t: &SessionTransaction, level: IsolationLevel) -> Option<&'static str> {
    if level == t.level {
        None
    } else if t.queried {
        Some("SET TRANSACTION ISOLATION LEVEL must be called before any query")
    } else if t.level.pins_snapshot() {
        Some("cannot change the isolation level of a transaction that has already fixed its snapshot")
    } else {
        None
    }
}

/// An isolation level as `default_transaction_isolation` and
/// `transaction_isolation` take it, quoted or not: PostgreSQL's four names.
/// `SERIALIZABLE` runs as `REPEATABLE READ` and `READ UNCOMMITTED` as
/// `READ COMMITTED`, as they do on `BEGIN` (see [`IsolationLevel`]).
fn parse_isolation_setting(value: &str) -> Option<IsolationLevel> {
    let v = value.trim().trim_matches('\'').trim_matches('"');
    match v.to_ascii_lowercase().as_str() {
        "serializable" => Some(serializable_level()),
        "repeatable read" => Some(IsolationLevel::RepeatableRead),
        "read committed" | "read uncommitted" => Some(IsolationLevel::ReadCommitted),
        _ => None,
    }
}

/// A boolean run-time parameter's value, as PostgreSQL reads one: `on`,
/// `off`, `true`, `false`, `yes`, `no`, `1`, `0`, or a unique prefix of one.
fn parse_bool_setting(value: &str) -> Option<bool> {
    let v = value.trim().trim_matches('\'').trim_matches('"').to_ascii_lowercase();
    if v.is_empty() {
        return None;
    }
    match v.as_str() {
        "1" | "on" => return Some(true),
        "0" | "of" | "off" => return Some(false),
        "o" => return None,
        _ => {}
    }
    if "true".starts_with(&v) || "yes".starts_with(&v) {
        Some(true)
    } else if "false".starts_with(&v) || "no".starts_with(&v) {
        Some(false)
    } else {
        None
    }
}

/// The error a value an isolation parameter does not take reports, as
/// PostgreSQL words it.
fn invalid_isolation_value(key: &str, value: &str) -> String {
    format!(
        "invalid value for parameter \"{}\": \"{}\" (available values: serializable, repeatable read, \
         read committed, read uncommitted)",
        key,
        value.trim().trim_matches('\'').trim_matches('"')
    )
}

/// Applies `SET`/`RESET` of `default_transaction_isolation` or
/// `default_transaction_read_only`: what a `BEGIN` naming no mode of its own
/// inherits, as `SET SESSION CHARACTERISTICS AS TRANSACTION` sets it.
///
/// `value` is what [`strip_setting`] returned: `None` for `RESET` or
/// `DEFAULT` (READ COMMITTED, read-write). A value the parameter does not
/// take is refused, never dropped. `SET LOCAL` outside a block warns and
/// changes nothing, as in PostgreSQL; inside one it lasts until the block
/// ends.
async fn set_transaction_default<S>(
    state: &mut SessionState,
    stream: &mut S,
    lower: &str,
    key: &str,
    value: Option<String>,
) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    let isolation = key == "default_transaction_isolation";
    // Parsed first: a refused value changes nothing, `SET LOCAL` included.
    let (level, read_only) = match &value {
        None => (Some(IsolationLevel::default()), Some(false)),
        Some(v) if isolation => match parse_isolation_setting(v) {
            Some(level) => (Some(level), None),
            None => return fail_statement(state, stream, "22023", &invalid_isolation_value(key, v)).await,
        },
        Some(v) => match parse_bool_setting(v) {
            Some(b) => (None, Some(b)),
            None => {
                let message = format!("parameter \"{}\" requires a Boolean value", key);
                return fail_statement(state, stream, "22023", &message).await;
            }
        },
    };
    let (level, read_only) = if isolation { (level, None) } else { (None, read_only) };
    if is_set_local(lower) {
        let (default_isolation, default_read_only) = (state.default_isolation, state.default_read_only);
        match state.transaction.as_mut() {
            None => {
                send_notice(stream, "25P01", "SET LOCAL can only be used in transaction blocks").await?;
                return send_command_complete(stream, "SET").await;
            }
            Some(t) => {
                if level.is_some() {
                    t.local_default_isolation.get_or_insert(default_isolation);
                }
                if read_only.is_some() {
                    t.local_default_read_only.get_or_insert(default_read_only);
                }
            }
        }
    }
    if let Some(level) = level {
        state.default_isolation = level;
    }
    if let Some(read_only) = read_only {
        state.default_read_only = read_only;
    }
    send_command_complete(stream, "SET").await
}

/// Applies `SET transaction_isolation` / `SET transaction_read_only`: the
/// open block's, as `SET TRANSACTION` sets them. Outside a block there is no
/// transaction for them to outlive the statement in, so PostgreSQL changes
/// nothing, and neither does this; a value they do not take is refused
/// either way. `RESET` changes nothing (the block keeps the level it began
/// with).
async fn set_current_transaction_mode<S>(
    state: &mut SessionState,
    stream: &mut S,
    key: &str,
    value: Option<String>,
) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    let Some(value) = value else {
        return send_command_complete(stream, "SET").await;
    };
    if key == "transaction_isolation" {
        let Some(level) = parse_isolation_setting(&value) else {
            return fail_statement(state, stream, "22023", &invalid_isolation_value(key, &value)).await;
        };
        let Some(t) = state.transaction.as_mut() else {
            return send_command_complete(stream, "SET").await;
        };
        if t.aborted {
            let message = "current transaction is aborted, commands ignored until end of transaction block";
            return fail_statement(state, stream, "25P02", message).await;
        }
        // As `SET TRANSACTION ISOLATION LEVEL`.
        if let Some(why) = isolation_change_refusal(t, level) {
            return fail_statement(state, stream, "25001", why).await;
        }
        if t.level != level {
            t.level = level;
            fix_snapshot(&t.database, t.id, level);
        }
    } else {
        let Some(read_only) = parse_bool_setting(&value) else {
            let message = format!("parameter \"{}\" requires a Boolean value", key);
            return fail_statement(state, stream, "22023", &message).await;
        };
        if let Some(t) = state.transaction.as_mut() {
            t.read_only = read_only;
        }
    }
    send_command_complete(stream, "SET").await
}

/// `RESET ALL`, and `DISCARD ALL | PLANS | TEMP | TEMPORARY | SEQUENCES`, as
/// PostgreSQL 17 answers them; `None` for any other statement.
///
/// - `RESET ALL`: [`SessionState::reset_all`].
/// - `DISCARD ALL`: refused inside a block (25001), as in PostgreSQL;
///   otherwise `RESET ALL`, every prepared statement deallocated and every
///   portal closed. The rest of what PostgreSQL's does (session
///   authorization, LISTEN, advisory locks, temporary tables, sequence
///   state) has nothing here to reset.
/// - `DISCARD PLANS`: every prepared statement's learned parse dropped, so
///   its next executions take the text path and learn it again.
/// - `DISCARD TEMP` and `DISCARD SEQUENCES`: nothing to discard (no
///   temporary tables, no per-session sequence state), so only answered.
async fn reset_or_discard<S>(state: &mut SessionState, stream: &mut S, lower: &str) -> io::Result<Option<bool>>
where
    S: AsyncWrite + Unpin,
{
    let words: Vec<&str> = lower.trim().trim_end_matches(';').split_whitespace().collect();
    let tag = match words.as_slice() {
        ["reset", "all"] => {
            state.reset_all();
            "RESET"
        }
        ["discard", "all"] => {
            if state.transaction.is_some() {
                fail_statement(state, stream, "25001", "DISCARD ALL cannot run inside a transaction block").await?;
                return Ok(Some(true));
            }
            state.reset_all();
            state.statements.clear();
            state.portals.clear();
            state.sql_prepared.clear();
            "DISCARD ALL"
        }
        ["discard", "plans"] => {
            for info in state.statements.values_mut() {
                info.prepared = PreparedSelect::default();
            }
            "DISCARD PLANS"
        }
        ["discard", "temp" | "temporary"] => "DISCARD TEMP",
        ["discard", "sequences"] => "DISCARD SEQUENCES",
        _ => return Ok(None),
    };
    send_command_complete(stream, tag).await?;
    Ok(Some(true))
}

/// Applies `SET`/`RESET` of one of the idle timeouts.
///
/// `value` is what [`strip_setting`] returned: `None` for `RESET` or
/// `DEFAULT`, which go back to the server's default rather than to zero.
async fn set_idle_timeout<S>(
    state: &mut SessionState,
    stream: &mut S,
    lower: &str,
    key: &str,
    kind: IdleKind,
    value: Option<String>,
) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    let new = match value {
        None => match kind {
            IdleKind::InTransaction => state.limits.idle_in_transaction_session_timeout,
            IdleKind::Session => state.limits.idle_session_timeout,
        },
        Some(value) => match parse_time_setting(&value, 1) {
            Ok(d) => d,
            Err(e) => {
                return fail_statement(
                    state,
                    stream,
                    "22023",
                    &format!("invalid value for parameter \"{}\": {}", key, e),
                )
                .await;
            }
        },
    };

    // As for `synchronous_commit`: `SET LOCAL` outside a block changes
    // nothing and says so, and inside one records the value to put back —
    // only this setting's, so the other timeout is left to whatever its own
    // statements in the block decide.
    let previous = match kind {
        IdleKind::InTransaction => state.idle_in_transaction_timeout,
        IdleKind::Session => state.idle_session_timeout,
    };
    if is_set_local(lower) {
        match state.transaction.as_mut() {
            None => {
                send_notice(
                    stream,
                    "25P01",
                    "SET LOCAL can only be used in transaction blocks",
                )
                .await?;
                return send_command_complete(stream, "SET").await;
            }
            Some(t) => {
                let record = match kind {
                    IdleKind::InTransaction => &mut t.local_idle_in_transaction,
                    IdleKind::Session => &mut t.local_idle_session,
                };
                record.get_or_insert(previous);
            }
        }
    } else if let Some(t) = state.transaction.as_mut() {
        // A plain `SET` (or `RESET`) after a `SET LOCAL` of the same setting
        // supersedes it: PostgreSQL keeps the session value once the block
        // commits. Leaving the record would put the pre-block value back and
        // silently drop the timeout the client just asked for.
        match kind {
            IdleKind::InTransaction => t.local_idle_in_transaction = None,
            IdleKind::Session => t.local_idle_session = None,
        }
    }

    match kind {
        IdleKind::InTransaction => state.idle_in_transaction_timeout = new,
        IdleKind::Session => state.idle_session_timeout = new,
    }
    let tag = if lower.trim_start().starts_with("reset") {
        "RESET"
    } else {
        "SET"
    };
    send_command_complete(stream, tag).await
}

/// Parses a time-valued setting as PostgreSQL does: a number, optionally
/// followed by one of `us`, `ms`, `s`, `min`, `h` or `d`, optionally quoted.
/// A bare number is in `base_unit_ms` milliseconds — `1` for the idle
/// timeouts, whose unit is milliseconds, and `1000` for
/// `authentication_timeout`, whose unit is seconds.
///
/// The result must fit PostgreSQL's range for these settings, 0 to
/// `i32::MAX` milliseconds. A positive value too small to round to a whole
/// millisecond is refused rather than rounded to zero, because zero means
/// "disabled" and a client that asked for a bound must not silently get none.
pub fn parse_time_setting(raw: &str, base_unit_ms: u64) -> Result<Duration, String> {
    let trimmed = raw.trim();
    let text = trimmed
        .strip_prefix('\'')
        .and_then(|v| v.strip_suffix('\''))
        .unwrap_or(trimmed)
        .trim();
    let split = text
        .find(|c: char| !(c.is_ascii_digit() || matches!(c, '.' | '-' | '+')))
        .unwrap_or(text.len());
    let (number, unit) = text.split_at(split);
    let number: f64 = number
        .parse()
        .map_err(|_| format!("\"{}\" is not a number with an optional time unit", trimmed))?;
    let unit_ms = match unit.trim() {
        "" => base_unit_ms as f64,
        "us" => 0.001,
        "ms" => 1.0,
        "s" => 1_000.0,
        "min" => 60_000.0,
        "h" => 3_600_000.0,
        "d" => 86_400_000.0,
        other => {
            return Err(format!(
                "\"{}\" is not a valid unit; valid units are \"us\", \"ms\", \"s\", \"min\", \"h\" and \"d\"",
                other
            ));
        }
    };
    let ms = (number * unit_ms).round();
    if !ms.is_finite() || ms < 0.0 || ms > i32::MAX as f64 {
        return Err(format!(
            "\"{}\" is outside the valid range (0 .. {} ms)",
            trimmed,
            i32::MAX
        ));
    }
    if ms == 0.0 && number > 0.0 {
        return Err(format!(
            "\"{}\" is less than one millisecond; use 0 to disable",
            trimmed
        ));
    }
    Ok(Duration::from_millis(ms as u64))
}

/// Renders a time setting as PostgreSQL's `SHOW` does: in the largest unit
/// that represents it exactly, and `0` for zero.
pub fn format_time_setting(value: Duration) -> String {
    let ms = value.as_millis();
    if ms == 0 {
        return "0".to_string();
    }
    for (unit, size) in [
        ("d", 86_400_000),
        ("h", 3_600_000),
        ("min", 60_000),
        ("s", 1_000),
    ] {
        if ms % size == 0 {
            return format!("{}{}", ms / size, unit);
        }
    }
    format!("{}ms", ms)
}

async fn handle_builtin_query<S>(
    state: &mut SessionState,
    stream: &mut S,
    stmt: &str,
    omit_description: bool,
) -> io::Result<bool>
where
    S: AsyncWrite + Unpin,
{
    let s = stmt.trim();
    let s_lower = s.to_ascii_lowercase();
    // `SET LOCAL rdb.global_txn = 'g'`: the gateway's id for the
    // multi-shard transaction this block is one part of, so the cluster's
    // deadlock detector can follow a cycle of waits across shards
    // (sharding-plan.md B4.2). Only inside a block: it names the block.
    #[cfg(feature = "sharding")]
    if let Some(v) = s_lower
        .trim_end_matches(';')
        .strip_prefix("set local rdb.global_txn")
        .map(|r| r.trim_start().trim_start_matches('=').trim_start_matches("to").trim().trim_matches('\''))
    {
        if v.is_empty() || v.len() > 128 {
            return Ok(false);
        }
        if let (Some(tx), Some(db)) = (state.current_tx(), state.catalog.get(&state.database_name)) {
            crate::core::shard::deadlock::tag(&db, tx, v, current_session_cancel().as_ref());
        }
        send_command_complete(stream, "SET").await?;
        return Ok(true);
    }


    // `SET ROLE r`, `SET ROLE NONE`, `RESET ROLE` (roles plan R2): act as a
    // role the session user is a member of, with that role's rights.
    if let Some(target) = set_role_target(&s_lower, s) {
        let base = state.session_user.clone().unwrap_or_else(|| state.principal.clone());
        match target {
            None => {
                if let Some(orig) = state.session_user.take() {
                    state.principal = orig;
                }
                send_command_complete(stream, if s_lower.starts_with("reset") { "RESET" } else { "SET" }).await?;
                return Ok(true);
            }
            Some(role) => {
                let Some(database) = state.catalog.get(&state.database_name) else {
                    return Ok(false);
                };
                let Some(r) = crate::auth::lookup_role(&database, &role).await else {
                    send_error_response(stream, "22023", &format!("role \"{role}\" does not exist")).await?;
                    return Ok(true);
                };
                let member = base.superuser
                    || match crate::core::rql::privileges::load_shared(&database, None).await {
                        Ok(rows) => crate::core::rql::privileges::settable_roles(&rows, &base.name).iter().any(|g| g == &r.name),
                        Err(_) => false,
                    };
                if !member {
                    send_error_response(stream, "42501", &format!("permission denied to set role \"{role}\"")).await?;
                    return Ok(true);
                }
                state.session_user.get_or_insert(base.clone());
                state.principal = Principal { name: r.name.clone(), superuser: r.is_superuser, authenticated: base.authenticated };
                send_command_complete(stream, "SET").await?;
                return Ok(true);
            }
        }
    }

    // `SET rdb.shard_part = on|off`: a Track A router's fan-out marks its
    // statements as one shard's part, so a keyless read may read the ranges
    // this shard owns (sharding-plan.md B1a.4).
    #[cfg(feature = "sharding")]
    if let Some(v) = s_lower
        .trim_end_matches(';')
        .strip_prefix("set rdb.shard_part")
        .map(|r| r.trim_start().trim_start_matches('=').trim_start_matches("to").trim().trim_matches('\''))
    {
        let on = match v {
            "on" | "true" | "1" => true,
            "off" | "false" | "0" => false,
            _ => return Ok(false),
        };
        if let Some(c) = current_session_cancel() {
            c.fan_out_part.store(on, std::sync::atomic::Ordering::Release);
        }
        send_command_complete(stream, "SET").await?;
        return Ok(true);
    }

    // `RESET ALL` and `DISCARD`: how a pool clears a connection between
    // borrowers (Npgsql sends `DISCARD ALL`). Both used to fail as a syntax
    // error, which was harmless while every `SET` was dropped; with the
    // transaction characteristics real, one borrower's `SET
    // default_transaction_isolation` decided the next borrower's blocks.
    if let Some(answered) = reset_or_discard(state, stream, &s_lower).await? {
        return Ok(answered);
    }

    // `synchronous_commit` is a real setting here, not a runtime parameter to be
    // acknowledged and dropped: it decides whether this session's commits wait
    // for their `fdatasync`. Answered before the branch below, which would hand
    // anything the engine recognises to the executor.
    if let Some(rest) = strip_setting(&s_lower, "synchronous_commit") {
        let local = is_set_local(&s_lower);
        // `SET LOCAL` outside a block has nothing to be local to. PostgreSQL
        // warns and changes nothing, and so does this: applying it to the
        // session instead would make a statement asking for one transaction's
        // durability quietly decide every later transaction's.
        if local && state.transaction.is_none() {
            send_notice(
                stream,
                "25P01",
                "SET LOCAL can only be used in transaction blocks",
            )
            .await?;
            send_command_complete(stream, "SET").await?;
            return Ok(true);
        }
        // Recorded before the change, and only for the first `SET LOCAL` in the
        // block, so what is put back at the end is the value the block started
        // with rather than whatever the previous `SET LOCAL` left.
        if local {
            let previous = state.synchronous_commit;
            if let Some(t) = state.transaction.as_mut() {
                t.local_synchronous_commit.get_or_insert(previous);
            }
        }
        match rest {
            // `RESET`, or `SET ... = DEFAULT`: back to following the server.
            None => {
                state.synchronous_commit = None;
                send_command_complete(stream, "SET").await?;
            }
            Some(value) => match crate::parse_synchronous_commit(&value) {
                Some(on) => {
                    state.synchronous_commit = Some(on);
                    send_command_complete(stream, "SET").await?;
                }
                None => {
                    send_error_response(
                        stream,
                        "22023",
                        &format!(
                            "invalid value for parameter \"synchronous_commit\": \"{}\" \
                             (use on, off, local, remote_write or remote_apply)",
                            value
                        ),
                    )
                    .await?;
                }
            },
        }
        return Ok(true);
    }

    // `statement_timeout` is a real setting here too, for the same reason
    // `synchronous_commit` is: something enforces it. Answered before the
    // generic branch below, which would acknowledge it and drop it — which is
    // what it did, while `SHOW` then reported `0`, so a client that set one was
    // told it had not taken and an operator was told statements were unbounded
    // when they had just been bounded.
    if let Some(rest) = strip_setting(&s_lower, "statement_timeout") {
        match rest {
            // `RESET`, or `SET … = DEFAULT`: back to the server's default,
            // which is no limit.
            None => {
                state.statement_timeout_ms = None;
                send_command_complete(stream, "SET").await?;
            }
            Some(value) => match parse_statement_timeout(&value) {
                Some(ms) => {
                    state.statement_timeout_ms = Some(ms);
                    send_command_complete(stream, "SET").await?;
                }
                None => {
                    send_error_response(
                        stream,
                        "22023",
                        &format!(
                            "invalid value for parameter \"statement_timeout\": \"{}\"",
                            value
                        ),
                    )
                    .await?;
                }
            },
        }
        return Ok(true);
    }

    // `partition_trace`: a NOTICE per statement on a partitioned table,
    // saying where its rows were looked for (docs/partitioning.md §2).
    // Answered before the generic branch, which would acknowledge and drop it.
    if let Some(rest) = strip_setting(&s_lower, "partition_trace") {
        match rest {
            None => {
                state.partition_trace = false;
                send_command_complete(stream, "SET").await?;
            }
            Some(value) => match parse_bool_setting(&value) {
                Some(on) => {
                    state.partition_trace = on;
                    send_command_complete(stream, "SET").await?;
                }
                None => {
                    send_error_response(
                        stream,
                        "22023",
                        &format!("parameter \"partition_trace\" requires a Boolean value: \"{}\"", value),
                    )
                    .await?;
                }
            },
        }
        return Ok(true);
    }

    // `statement_memory` bounds what one statement may hold (53200 past it;
    // `0` is no bound): a real setting, as `lock_timeout` is.
    if let Some(rest) = strip_setting(&s_lower, "statement_memory") {
        match rest {
            None => {
                state.statement_memory = None;
                send_command_complete(stream, "SET").await?;
            }
            Some(value) => match parse_memory_setting(&value) {
                Some(bytes) => {
                    state.statement_memory = Some(bytes);
                    send_command_complete(stream, "SET").await?;
                }
                None => {
                    send_error_response(
                        stream,
                        "22023",
                        &format!(
                            "invalid value for parameter \"statement_memory\": \"{}\" (write it as 256MB, 1GB, or kilobytes; 0 is no budget)",
                            value
                        ),
                    )
                    .await?;
                }
            },
        }
        return Ok(true);
    }

    // `lock_timeout` bounds every table-lock wait (55P03 past it; `0` is no
    // bound), so it is a real setting, answered before the generic branch
    // that would acknowledge it and drop it.
    if let Some(rest) = strip_setting(&s_lower, "lock_timeout") {
        match rest {
            None => {
                state.lock_timeout_ms = None;
                send_command_complete(stream, "SET").await?;
            }
            Some(value) => match parse_statement_timeout(&value) {
                Some(ms) => {
                    state.lock_timeout_ms = Some(ms);
                    send_command_complete(stream, "SET").await?;
                }
                None => {
                    send_error_response(
                        stream,
                        "22023",
                        &format!("invalid value for parameter \"lock_timeout\": \"{}\"", value),
                    )
                    .await?;
                }
            },
        }
        return Ok(true);
    }

    // `rdb.shape_change` (Q2): what an `Execute` whose result changed shape
    // since its `Describe` answers. A real setting, so a value it does not
    // know is refused rather than acknowledged and dropped. `SET LOCAL` is
    // taken as a session setting, as `lock_timeout`'s is.
    if let Some(rest) = strip_setting(&s_lower, ShapeChangeMode::SETTING) {
        match rest {
            None => {
                state.shape_change = ShapeChangeMode::default();
                send_command_complete(stream, "SET").await?;
            }
            Some(value) => match ShapeChangeMode::parse(&value) {
                Some(mode) => {
                    state.shape_change = mode;
                    send_command_complete(stream, "SET").await?;
                }
                None => {
                    fail_statement(
                        state,
                        stream,
                        "22023",
                        &format!(
                            "invalid value for parameter \"{}\": \"{}\" (use auto, rowdescription or error)",
                            ShapeChangeMode::SETTING,
                            value
                        ),
                    )
                    .await?;
                }
            },
        }
        return Ok(true);
    }

    // The idle timeouts are enforced, so they are real settings too: a `SET`
    // acknowledged and dropped would let a pool believe its sessions are
    // bounded when nothing bounds them.
    for (key, kind) in [
        ("idle_in_transaction_session_timeout", IdleKind::InTransaction),
        ("idle_session_timeout", IdleKind::Session),
    ] {
        if let Some(value) = strip_setting(&s_lower, key) {
            set_idle_timeout(state, stream, &s_lower, key, kind, value).await?;
            return Ok(true);
        }
    }

    // The transaction characteristics as run-time parameters. Each used to
    // fall through to the blanket `SET` below, acknowledged and dropped: a
    // session that set `default_transaction_isolation = 'repeatable read'`
    // got READ COMMITTED blocks, which saw other sessions' commits, and
    // `SHOW` said read committed.
    if let Some((key, value)) = ["default_transaction_isolation", "default_transaction_read_only"]
        .into_iter()
        .find_map(|key| strip_setting(&s_lower, key).map(|value| (key, value)))
    {
        set_transaction_default(state, stream, &s_lower, key, value).await?;
        return Ok(true);
    }
    if let Some((key, value)) = ["transaction_isolation", "transaction_read_only"]
        .into_iter()
        .find_map(|key| strip_setting(&s_lower, key).map(|value| (key, value)))
    {
        set_current_transaction_mode(state, stream, key, value).await?;
        return Ok(true);
    }

    // Server-wide, fixed at start-up. `SHOW` reports them, so a `SET` that
    // was acknowledged would leave the two disagreeing; PostgreSQL refuses it.
    for key in ["max_connections", "authentication_timeout"] {
        if strip_setting(&s_lower, key).is_some() {
            fail_statement(
                state,
                stream,
                "55P02",
                &format!(
                    "parameter \"{}\" cannot be changed without restarting the server",
                    key
                ),
            )
            .await?;
            return Ok(true);
        }
    }

    // `SET`/`SHOW` are two things at once: PostgreSQL runtime parameters, which
    // psql and every driver send on connect and which mean nothing here, and the
    // engine's own configuration surface — `SET FILTER ...`, `SHOW REPLICATION`,
    // `SHOW BACKUPS`.
    //
    // Answering them all generically swallowed the second kind: `SET FILTER
    // max_f = 20` was accepted and did nothing, and `SHOW FILTER` came back as
    // an empty column named "filter". Only over the Postgres wire — the rastcp
    // path routes to the executor and was always fine, which is why it went
    // unnoticed.
    //
    // So ask the executor first. Anything it recognises is a real statement and
    // belongs to it; only what it does not recognise is a runtime parameter to
    // be acknowledged and dropped. That keeps every engine statement working
    // without each subsystem having to add its own prefix guard here, which is
    // what three of them were starting to do.
    // `SHOW DATABASES` is answered above the engine, by the catalogue, so
    // `recognize_query_purpose` does not see it — and without this it fell
    // through to the runtime-parameter branch below and came back as an empty
    // column named "databases". Same trap the comment above describes, one
    // layer up.
    if (s_lower.starts_with("set ")
        || s_lower.starts_with("show ")
        || s_lower.starts_with("reset "))
        && (recognize_query_purpose(s).is_some() || parse_database_statement(s).is_some())
    {
        return Ok(false);
    }

    // SET statements (psql uses these on connect). A plain parameter is kept
    // for `SHOW` and `current_setting` to read back (`plain_setting`); one
    // whose value decides how this server behaves is acknowledged and
    // reported as the server has it, as before.
    if s_lower.starts_with("set ") || s_lower.starts_with("reset ") {
        let Some((local, key, value)) = plain_setting(s) else {
            // `RESET TimeZone` and the like: back to what it always is here.
            if let Some(key) = s_lower.trim().trim_end_matches(';').strip_prefix("reset ") {
                if !is_plain_setting_name(key.trim()) {
                    return Ok(false);
                }
                send_command_complete(stream, "RESET").await?;
                return Ok(true);
            }
            send_command_complete(stream, "SET").await?;
            return Ok(true);
        };
        if local && state.transaction.is_none() {
            send_notice(stream, "25P01", "SET LOCAL can only be used in transaction blocks").await?;
        } else if local {
            // A custom parameter (`myapp.x`) set only for the block is
            // still defined after it, as the empty string, as PostgreSQL's
            // placeholder is.
            if key.contains('.') {
                state.settings.entry(key.clone()).or_default();
            }
            if let Some(t) = state.transaction.as_mut() {
                match value {
                    Some(v) => {
                        t.local_settings.insert(key, v);
                    }
                    None => {
                        t.local_settings.remove(&key);
                    }
                }
            }
        } else {
            if let Some(t) = state.transaction.as_mut() {
                t.local_settings.remove(&key);
            }
            match value {
                Some(v) => {
                    state.settings.insert(key, v);
                }
                // A custom parameter's default is the empty string.
                None if key.contains('.') => {
                    state.settings.insert(key, String::new());
                }
                None => {
                    state.settings.remove(&key);
                }
            }
        }
        send_command_complete(stream, if s_lower.starts_with("reset ") { "RESET" } else { "SET" }).await?;
        return Ok(true);
    }

    // DDL the engine accepts without acting on. Each carries a reason: an index
    // is unnecessary because the engine maintains its own, and the rest name
    // machinery RasterizedDB does not have. Logged rather than silent, so a
    // migration that depended on one is traceable.
    // Never in place of the engine. The no-op list is consulted before the
    // executor, so an entry naming a statement the engine implements would
    // answer `CommandComplete` and run nothing — which is how `VACUUM` came to
    // work over the native protocol and do nothing over this one. The list no
    // longer names such a statement; this makes a future one that does fail
    // safe rather than silently.
    // A partial or expression index, accepted without being built, is
    // recorded so the catalogue lists it and its name is taken; DROP INDEX
    // removes it (`rql::declared_indexes`). Before the engine is handed a
    // statement it recognises: a schema-qualified DROP INDEX of a declared
    // index went to the engine, which found no index and answered success.
    // Only what the engine would otherwise accept without acting: a GIN
    // over `to_tsvector`, a document path or plain columns is built.
    if let Some(declared) = crate::core::rql::declared_indexes::parse_create(s)
        .filter(|_| crate::core::rql::lexer_alter::no_op_reason(s).is_some())
    {
        if let Some(database) = state.catalog.get(&state.database_name) {
            if let Err((code, message)) = crate::core::rql::declared_indexes::store(&database, &declared, state.current_tx()).await {
                fail_statement(state, stream, code, &message).await?;
                return Ok(true);
            }
        }
        send_command_complete(stream, "CREATE INDEX").await?;
        return Ok(true);
    }
    if let Some((names, if_exists)) = crate::core::rql::declared_indexes::parse_drop(s) {
        if let Some(database) = state.catalog.get(&state.database_name) {
            let held = crate::core::rql::declared_indexes::load(&database, state.current_tx()).await;
            // Only a statement whose every name is declared is answered here;
            // any other goes on to the engine's DROP INDEX.
            if !held.is_empty() && names.iter().all(|n| crate::core::rql::declared_indexes::resolve(&held, n).is_some()) {
                if let Err(e) = crate::core::rql::declared_indexes::drop(&database, &names, state.current_tx()).await {
                    fail_statement(state, stream, "XX000", &e).await?;
                    return Ok(true);
                }
                let _ = if_exists;
                send_command_complete(stream, "DROP INDEX").await?;
                return Ok(true);
            }
        }
    }
    if crate::core::rql::lexer_alter::no_op_reason(s).is_some()
        && recognize_query_purpose(s).is_some()
    {
        return Ok(false);
    }

    // `ANALYZE` names tables, and runs nothing: a statement after it is
    // refused as PostgreSQL refuses it, and a table that is not there is
    // reported, rather than both answering success.
    if let Some(parsed) = crate::core::rql::lexer_alter::parse_analyze(s) {
        match parsed {
            Err(message) => {
                fail_statement(state, stream, "42601", &message).await?;
                return Ok(true);
            }
            Ok(tables) => {
                // A temporary table arrives here under its real name
                // (`temp_tables::rewrite`). A view is skipped with
                // PostgreSQL's warning; only a name that is neither is
                // refused.
                if let Some(database) = state.catalog.get(&state.database_name) {
                    let tx = state.current_tx();
                    for table in &tables {
                        if database.has_table(table) {
                            continue;
                        }
                        match crate::core::rql::views::lookup(&database, table, tx).await {
                            Ok(Some(_)) => {
                                crate::core::notice::push(
                                    "WARNING",
                                    "01000",
                                    format!("skipping \"{table}\" --- cannot analyze non-tables"),
                                );
                            }
                            _ => {
                                fail_statement(
                                    state,
                                    stream,
                                    "42P01",
                                    &format!("relation \"{table}\" does not exist"),
                                )
                                .await?;
                                return Ok(true);
                            }
                        }
                    }
                }
            }
        }
    }

    // `COMMENT ON TABLE | VIEW | COLUMN`: stored (`rql::comments`). A comment
    // on another kind of object is still accepted below without acting.
    if let Some(parsed) = crate::core::rql::comments::parse(s) {
        let comment = match parsed {
            Ok(comment) => comment,
            Err(message) => {
                fail_statement(state, stream, "42601", &message).await?;
                return Ok(true);
            }
        };
        if let Some(database) = state.catalog.get(&state.database_name) {
            if let Err((code, message)) = crate::core::rql::comments::store(&database, &comment, state.current_tx()).await {
                fail_statement(state, stream, code, &message).await?;
                return Ok(true);
            }
        }
        send_command_complete(stream, "COMMENT").await?;
        return Ok(true);
    }

    if let Some(reason) = crate::core::rql::lexer_alter::no_op_reason(s) {
        log::info!(
            "accepted without acting: {} ({})",
            s.lines().next().unwrap_or(s),
            reason
        );
        // PostgreSQL's tags: one word for these two, the first two words
        // (`CREATE EXTENSION`, `DROP SCHEMA`) for the rest. Two words made
        // `ANALYZE ORDERS` and `COMMENT ON`.
        let first = s.split_whitespace().next().unwrap_or("").to_ascii_uppercase();
        let tag = match first.as_str() {
            "ANALYZE" | "ANALYSE" => "ANALYZE".to_string(),
            "COMMENT" => "COMMENT".to_string(),
            _ => s
                .split_whitespace()
                .take(2)
                .map(|w| w.to_ascii_uppercase())
                .collect::<Vec<_>>()
                .join(" "),
        };
        send_command_complete(stream, &tag).await?;
        return Ok(true);
    }

    // `SELECT 1` is not answered here: it was, as text, before FROM-less
    // SELECTs had a path of their own, and a client that bound binary results
    // read the text "1" as a malformed int4 under an int4 description. The
    // FROM-less path (`rql::no_from`) honours the result formats.

    // The function PostgreSQL's own extension offers for this. Answered here
    // rather than by the row evaluator, which has no way to reach the statement
    // log — the same reason `pg_current_wal_lsn()` is rewritten before it gets
    // there. `RESET QUERY STATS` is the engine's own spelling of it.
    if s_lower.starts_with("select pg_stat_statements_reset(") && s_lower.ends_with(')') {
        if !state.principal.may_administer() {
            fail_statement(
                state,
                stream,
                "42501",
                "permission denied: pg_stat_statements_reset requires superuser",
            )
            .await?;
            return Ok(true);
        }
        #[cfg(feature = "query_stats")]
        crate::core::query_stats::reset();
        if !omit_description {
            send_row_description(stream, &[("pg_stat_statements_reset", DbType::STRING)], &[])
                .await?;
        }
        send_data_row(stream, &[Some(b"")]).await?;
        send_command_complete(stream, "SELECT 1").await?;
        return Ok(true);
    }

    // `SELECT set_config(name, value, is_local)`: the `SET` it is, run by the
    // branches here, answering the value it leaves. Its error, when the
    // `SET` has one, is the statement's.
    if let Some((name, value, local)) = set_config_call(s) {
        let set = format!(
            "SET {}{} = '{}'",
            if local { "LOCAL " } else { "" },
            name,
            value.replace('\'', "''")
        );
        let mut replies: Vec<u8> = Vec::new();
        // Its replies are this one's to read, not the client's
        // (`internal_run`): held, its `CommandComplete` ended this reply.
        let handled = internal_run(Box::pin(handle_builtin_query(state, &mut replies, &set, true))).await?;
        if replies.first() == Some(&b'E') {
            stream.write_all(&replies).await?;
            return Ok(true);
        }
        if !handled {
            fail_statement(state, stream, "0A000", &format!("set_config of \"{name}\" is not supported")).await?;
            return Ok(true);
        }
        // The value it set. A local one outside a block lasts only this
        // statement, but is still what it answers, as PostgreSQL's does.
        let now = if local && state.transaction.is_none() {
            value
        } else {
            show_parameter(state, &name.to_ascii_lowercase()).unwrap_or(value)
        };
        if !omit_description {
            send_row_description(stream, &[("set_config", DbType::STRING)], &[]).await?;
        }
        send_data_row(stream, &[Some(now.as_bytes())]).await?;
        send_command_complete(stream, "SELECT 1").await?;
        return Ok(true);
    }

    if s_lower == "select version()" {
        if !omit_description {
            send_row_description(stream, &[("version", DbType::STRING)], &[]).await?;
        }
        send_data_row(stream, &[Some(SERVER_VERSION_TEXT.as_bytes())]).await?;
        send_command_complete(stream, "SELECT 1").await?;
        return Ok(true);
    }

    if s_lower.starts_with("show ") {
        let key = s_lower[5..].trim();
        // The grammar's multi-word forms, each another name for a parameter
        // (and labelled by it): pgjdbc's getTransactionIsolation() sends the
        // first, and Keycloak could not open a connection without it.
        let key = match key.split_whitespace().collect::<Vec<_>>().join(" ").as_str() {
            "transaction isolation level" => "transaction_isolation",
            "time zone" => "timezone",
            "session authorization" => "session_authorization",
            _ => key,
        };
        // A parameter this server does not have is an error, as it is in
        // PostgreSQL. It used to be answered with an empty string under a
        // success tag, so `SHOW transaction_isolation` — which JDBC and psql
        // both issue — told the client the level was "".
        let Some(value) = show_parameter(state, key) else {
            fail_statement(
                state,
                stream,
                "42704",
                &format!("unrecognized configuration parameter \"{}\"", key),
            )
            .await?;
            return Ok(true);
        };

        if !omit_description {
            send_row_description(stream, &[(key, DbType::STRING)], &[]).await?;
        }
        send_data_row(stream, &[Some(value.as_bytes())]).await?;
        send_command_complete(stream, "SHOW").await?;
        return Ok(true);
    }

    Ok(false)
}

/// The relation `SELECT rdb_index_checkpoint('t')` (or `'t'::regclass`)
/// names, as a `Result` so a malformed argument is an error rather than a
/// statement the engine misreads; `None` for any other statement. A
/// function, not grammar (§3: new grammar has repeatedly mis-parsed here).
pub(crate) fn parse_index_checkpoint(stmt: &str) -> Option<Result<String, String>> {
    parse_regclass_call(stmt, "rdb_index_checkpoint")
}

/// The relation `SELECT rdb_index_check('t')` (or `'t'::regclass`) names,
/// as [`parse_index_checkpoint`] reads its argument (B18).
fn parse_index_check(stmt: &str) -> Option<Result<String, String>> {
    parse_regclass_call(stmt, "rdb_index_check")
}

/// Whether `stmt` is `SELECT rdb_index_check(…)`, `rdb_verify_table(…)` or
/// `rdb_verify_database()`, which only this path answers: a native
/// connection runs them here (`NativeSession::needs_session_path`).
pub(crate) fn names_admin_function(stmt: &str) -> bool {
    parse_index_check(stmt).is_some() || parse_verify(stmt).is_some()
}

/// `SELECT rdb_verify_table('t')` (`Some(Ok(Some(t)))`) or `SELECT
/// rdb_verify_database()` (`Some(Ok(None))`); `None` for anything else.
fn parse_verify(stmt: &str) -> Option<Result<Option<String>, String>> {
    if let Some(name) = parse_regclass_call(stmt, "rdb_verify_table") {
        return Some(name.map(Some));
    }
    let s = stmt.trim();
    if !matches!(s.as_bytes().first(), Some(b's' | b'S')) {
        return None;
    }
    let s = s.trim_end_matches(';').trim_end();
    let words: String = s.split_whitespace().collect::<Vec<_>>().join(" ");
    words.eq_ignore_ascii_case("select rdb_verify_database()").then_some(Ok(None))
}

/// `rdb_verify_table` / `rdb_verify_database` (core/verify.rs). Superuser
/// only: it reads every value of every table. One row per table, a notice
/// per remark, and an error-level notice (still a result) for each table
/// that failed, so a script can read the `result` column.
async fn run_verify<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    target: Result<Option<String>, String>,
    omit_description: bool,
) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    if !state.principal.may_administer() {
        return fail_statement(state, stream, "42501", "permission denied: rdb_verify requires superuser").await;
    }
    let target = match target {
        Ok(target) => target,
        Err(e) => return fail_statement(state, stream, "22023", &e).await,
    };
    let block = state.transaction.as_ref().map(|t| t.id);
    let verdicts = match &target {
        Some(name) => {
            if database.relation(name).is_none() {
                return fail_statement(state, stream, "42P01", &format!("relation \"{name}\" does not exist")).await;
            }
            vec![crate::core::verify::verify_table(database, name, block).await]
        }
        None => crate::core::verify::verify_database(database, block).await,
    };
    for v in &verdicts {
        for note in &v.notes {
            send_notice(stream, "01000", &format!("{}: {note}", v.table)).await?;
        }
        if !v.ok() {
            log::error!("rdb_verify: table {} FAILED: {}", v.table, v.problems.join("; "));
            send_notice(stream, "XX001", &format!("{}: {}", v.table, v.result())).await?;
        }
    }
    if !omit_description {
        let fields: Vec<(&str, DbType)> = crate::core::verify::COLUMNS.iter().map(|c| (*c, DbType::STRING)).collect();
        send_row_description(stream, &fields, &[]).await?;
    }
    for v in &verdicts {
        let values = [
            v.table.clone(),
            v.rows_decoded.to_string(),
            v.columns.to_string(),
            v.index_result.clone(),
            v.checksum_result.clone(),
            v.result(),
        ];
        let cells: Vec<Option<&[u8]>> = values.iter().map(|x| Some(x.as_bytes())).collect();
        send_data_row(stream, &cells).await?;
    }
    send_command_complete(stream, &format!("SELECT {}", verdicts.len())).await
}

/// `SELECT <function>('t')`, `<function>` one of the index store's
/// functions taking a `regclass`: the name, or why the argument is not one.
/// The parenthesis right after the name keeps one function's name from
/// matching another's that it prefixes.
fn parse_regclass_call(stmt: &str, function: &str) -> Option<Result<String, String>> {
    // Every statement passes here: anything not opening with `s` is turned
    // away on its first byte.
    let s = stmt.trim_start();
    if !matches!(s.as_bytes().first(), Some(b's' | b'S')) {
        return None;
    }
    let s = s.trim_end().trim_end_matches(';').trim_end();
    // `select <function>(`, compared piece by piece: built as one string it
    // was an allocation for every `SELECT` a client sent.
    let head_len = "select ".len() + function.len() + 1;
    let is_call = s.get(..head_len).is_some_and(|h| {
        let h = h.as_bytes();
        h[.."select ".len()].eq_ignore_ascii_case(b"select ")
            && h["select ".len()..head_len - 1].eq_ignore_ascii_case(function.as_bytes())
            && h[head_len - 1] == b'('
    });
    if !is_call || !s.ends_with(')') {
        return None;
    }
    let arg = s[head_len..s.len() - 1].trim();
    let arg = match arg.len().checked_sub("::regclass".len()) {
        Some(at) if arg.is_char_boundary(at) && arg[at..].eq_ignore_ascii_case("::regclass") => arg[..at].trim_end(),
        _ => arg,
    };
    let name = if let Some(inner) = arg.strip_prefix('\'').and_then(|a| a.strip_suffix('\'')) {
        inner.replace("''", "'")
    } else {
        return Some(Err(format!(
            "{function} takes a table name as a string literal, as in \
             {function}('t'), not {arg}"
        )));
    };
    // A quoted identifier inside the literal, as `regclass` input allows.
    let name = match name.strip_prefix('"').and_then(|n| n.strip_suffix('"')) {
        Some(inner) => inner.replace("\"\"", "\""),
        None => name,
    };
    Some(Ok(name))
}

/// `rdb_index_checkpoint(t)`: a mandatory seal of `t`'s file set, or of
/// every materialized partition of a partitioned `t` (B13). Superuser only:
/// a mandatory seal stalls the table's writers for its run. One row, a
/// summary; a notice for each file set not left clean, and for each this
/// transaction has written (§3: it would otherwise wait `seal_timeout` on
/// its own ticket).
async fn run_index_checkpoint<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    name: Result<String, String>,
    omit_description: bool,
) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    if !state.principal.may_administer() {
        return fail_statement(state, stream, "42501", "permission denied: rdb_index_checkpoint requires superuser").await;
    }
    let name = match name {
        Ok(name) => name,
        Err(e) => return fail_statement(state, stream, "22023", &e).await,
    };
    let block = state.transaction.as_ref().map(|t| t.id);
    let report = match database.index_checkpoint(&name, block).await {
        Ok(report) => report,
        Err(e) if e.contains("does not exist") => return fail_statement(state, stream, "42P01", &e).await,
        Err(e) => return fail_statement(state, stream, "XX000", &e).await,
    };
    for own in &report.own_writes {
        send_notice(
            stream,
            "01000",
            &format!("{own} was not checkpointed: this transaction has written it; run rdb_index_checkpoint after it ends"),
        )
        .await?;
    }
    for sealed in report.sealed.iter().filter(|s| !s.outcome.is_clean()) {
        send_notice(stream, "01000", &format!("{}: {}", sealed.name, sealed.outcome.describe())).await?;
    }
    let (clean, of) = report.clean();
    if !omit_description {
        send_row_description(stream, &[("rdb_index_checkpoint", DbType::STRING)], &[]).await?;
    }
    let summary = format!("{clean} of {of} clean");
    send_data_row(stream, &[Some(summary.as_bytes())]).await?;
    send_command_complete(stream, "SELECT 1").await
}

/// `rdb_index_check`'s columns. Text, every one: the reply is built above
/// the engine, which cannot honour a binary result format, and a text
/// column's bytes are the same in both.
const INDEX_CHECK_COLUMNS: [&str; 8] = [
    "relation",
    "file_sets",
    "rows_checked",
    "index_entries",
    "missing_entries",
    "filter_values",
    "filter_misses",
    "result",
];

/// `rdb_index_check(t)`: the audit's check of `t`'s file set now, or of
/// every materialized partition of a partitioned `t`, rebuilding in place
/// what it finds missing (B18). Superuser only, as the checkpoint is: it
/// reads every row and may rebuild the table's indexes. One row of
/// findings; a notice per problem found and per part not compared.
/// Refuses an unknown name (42P01) and an index or catalogue view (42809)
/// before reading anything.
async fn run_index_check<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    name: Result<String, String>,
    omit_description: bool,
) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    use crate::core::database::index_checkpoint::CheckRefusal;
    if !state.principal.may_administer() {
        return fail_statement(state, stream, "42501", "permission denied: rdb_index_check requires superuser").await;
    }
    let name = match name {
        Ok(name) => name,
        Err(e) => return fail_statement(state, stream, "22023", &e).await,
    };
    let block = state.transaction.as_ref().map(|t| t.id);
    let report = match database.index_check(&name, block).await {
        Ok(report) => report,
        Err(CheckRefusal::NotFound(e)) => return fail_statement(state, stream, "42P01", &e).await,
        Err(CheckRefusal::NotATable(e)) => return fail_statement(state, stream, "42809", &e).await,
        Err(CheckRefusal::Other(e)) => return fail_statement(state, stream, "XX000", &e).await,
    };
    for c in &report.checked {
        match c.outcome.findings() {
            Some(f) => {
                for e in &f.examples {
                    send_notice(stream, "01000", &format!("{}: {e}", c.name)).await?;
                }
                for skipped in &f.skipped {
                    send_notice(stream, "01000", &format!("{}: not compared: {skipped}", c.name)).await?;
                }
            }
            None => send_notice(stream, "01000", &format!("{}: {}", c.name, c.outcome.describe())).await?,
        }
    }
    let f = report.findings();
    if !omit_description {
        let fields: Vec<(&str, DbType)> = INDEX_CHECK_COLUMNS.iter().map(|c| (*c, DbType::STRING)).collect();
        send_row_description(stream, &fields, &[]).await?;
    }
    let values = [
        name,
        report.checked.len().to_string(),
        f.rows.to_string(),
        f.entries.to_string(),
        f.missing_entries.to_string(),
        f.filter_checked.to_string(),
        f.filter_misses.to_string(),
        report.result(),
    ];
    let cells: Vec<Option<&[u8]>> = values.iter().map(|v| Some(v.as_bytes())).collect();
    send_data_row(stream, &cells).await?;
    send_command_complete(stream, "SELECT 1").await
}

/// The TCP port this server's pgwire listener took (`SHOW port`); 5432
/// until one is bound, as PostgreSQL's default.
static LISTEN_PORT: std::sync::atomic::AtomicU16 = std::sync::atomic::AtomicU16::new(5432);

/// The value of a run-time parameter as `SHOW` reports it, or `None` for one
/// this server does not have.
///
/// The session-dependent ones are answered from the session: the isolation
/// level and access mode a client set are what it reads back, and
/// `is_superuser` is what the client was authenticated as.
fn show_parameter(state: &SessionState, key: &str) -> Option<String> {
    // A plain parameter as this session set it, its block's `SET LOCAL`
    // first (`SessionState::settings`).
    if let Some(value) = state
        .transaction
        .as_ref()
        .and_then(|t| t.local_settings.get(key))
        .or_else(|| state.settings.get(key))
    {
        return Some(value.clone());
    }
    let level_name = |level: IsolationLevel| match level {
        IsolationLevel::ReadCommitted => "read committed",
        IsolationLevel::RepeatableRead => "repeatable read",
        IsolationLevel::Serializable => "serializable",
    };
    let on_off = |b: bool| if b { "on" } else { "off" };
    let value = match key {
        "server_version" => "16.3".to_string(),
        "server_version_num" => "160003".to_string(),
        "server_encoding" | "client_encoding" => "UTF8".to_string(),
        "datestyle" => "ISO, MDY".to_string(),
        "intervalstyle" => "postgres".to_string(),
        "standard_conforming_strings" | "integer_datetimes" => "on".to_string(),
        "timezone" | "log_timezone" => "UTC".to_string(),
        "search_path" => "\"$user\", public".to_string(),
        "application_name" => String::new(),
        "max_identifier_length" => "63".to_string(),
        // The read-only presets drivers ask for: pgjdbc's getImportedKeys
        // reads max_index_keys and fails without it (Liquibase's foreign key
        // preconditions, Keycloak).
        "max_index_keys" => "32".to_string(),
        "max_function_args" => "100".to_string(),
        "block_size" | "wal_block_size" => "8192".to_string(),
        "segment_size" => "131072".to_string(),
        "data_checksums" => "on".to_string(),
        "lc_collate" | "lc_ctype" => "C".to_string(),
        "is_superuser" => on_off(state.principal.may_administer()).to_string(),
        "session_authorization" | "role" => state.principal.name.clone(),
        "transaction_isolation" => level_name(
            state
                .transaction
                .as_ref()
                .map(|t| t.level)
                .unwrap_or(state.default_isolation),
        )
        .to_string(),
        "default_transaction_isolation" => level_name(state.default_isolation).to_string(),
        "transaction_read_only" => on_off(
            state
                .transaction
                .as_ref()
                .map(|t| t.read_only)
                .unwrap_or(state.default_read_only),
        )
        .to_string(),
        "default_transaction_read_only" => on_off(state.default_read_only).to_string(),
        // Reported as this session sees it: its own setting if it made one, the
        // server's otherwise.
        "synchronous_commit" => on_off(state.synchronous_commit()).to_string(),
        "wal_writer_delay" => format!("{}ms", crate::wal_writer_delay_ms()),
        // Keycloak reads it at every start; a logical replication consumer
        // (Debezium) refuses to stream below `logical`.
        "wal_level" => if cfg!(feature = "logical_replication") { "logical" } else { "replica" }.to_string(),
        // Reported as this session set it. It used to answer a hardcoded "0"
        // whatever had been set, which reads as "no timeout configured" — so a
        // client that set one, and an operator checking whether statements were
        // bounded, were both told the opposite of the truth.
        // In the largest unit that divides it exactly, as PostgreSQL prints
        // it (`5s`, not `5000ms`).
        "statement_timeout" => match state.statement_timeout_ms {
            Some(ms) => format_time_setting(Duration::from_millis(ms)),
            None => "0".to_string(),
        },
        "partition_trace" => on_off(state.partition_trace).to_string(),
        // Enforced on every table-lock wait, and reported as this session set
        // it: `0` (no bound) unless it set one.
        "lock_timeout" => match state.lock_timeout_ms {
            Some(ms) if ms > 0 => format_time_setting(Duration::from_millis(ms)),
            _ => "0".to_string(),
        },
        // The budget this session's statements run under: its own, else the
        // server's `--statement-memory`.
        "statement_memory" => format_memory_setting(
            state.statement_memory.unwrap_or_else(crate::core::cancel::default_memory_budget),
        ),
        // Enforced per session (see `idle_limit`), and reported as this
        // session has them.
        "idle_in_transaction_session_timeout" => {
            format_time_setting(state.idle_in_transaction_timeout)
        }
        "idle_session_timeout" => format_time_setting(state.idle_session_timeout),
        // Q2: this session's reply to an `Execute` whose result changed
        // shape since its `Describe`.
        ShapeChangeMode::SETTING => state.shape_change.name().to_string(),
        "max_connections" => state.limits.max_connections.to_string(),
        "authentication_timeout" => format_time_setting(state.limits.handshake_timeout),
        // The server-wide parameters a monitor reads (Studio's PostgreSQL
        // panels, pgAdmin's dashboard), as this engine has them: no WAL
        // archiving (backups go through `BACKUP`), no PostgreSQL standbys
        // (replication is between this engine's own peers), no tablespaces
        // beyond `pg_default`. Unknown, they failed the whole statement.
        "archive_mode" => "off".to_string(),
        "archive_command" | "cluster_name" | "default_tablespace" | "synchronous_standby_names"
        | "temp_tablespaces" => String::new(),
        "archive_timeout" | "max_wal_senders" | "max_replication_slots" | "wal_keep_size" => "0".to_string(),
        "checkpoint_timeout" => "5min".to_string(),
        "autovacuum" => "on".to_string(),
        "shared_buffers" => "128MB".to_string(),
        "listen_addresses" => "*".to_string(),
        "port" => LISTEN_PORT.load(Ordering::Relaxed).to_string(),
        // The data directory is a superuser's to read, as in PostgreSQL
        // (pg_read_all_settings): it says where on the host the data is.
        "data_directory" if state.principal.may_administer() => state
            .catalog
            .root_path()
            .map(|p| p.display().to_string())
            .unwrap_or_default(),
        _ => return None,
    };
    Some(value)
}

/// The type a column is reported as.
///
/// A JSON column stores a `UUID` referencing the row its document was mapped
/// to, but the client declared it JSON and is handed the document, so it is
/// advertised as text rather than as an identifier.
fn reported_type(
    field: &crate::core::row::schema::SchemaField,
    schema: &crate::core::row::schema::TableSchema,
) -> DbType {
    reported_type_of(field, &schema.json_columns)
}

/// The type a column is advertised as, given the table's JSON columns.
///
/// A JSON column stores a `UUID` pointing at the document's rows, but what goes
/// over the wire is the document as text. Advertising the storage type made a
/// typed client reject the column outright — sqlx refused
/// `Option<serde_json::Value>` against "SQL type UUID" — even though the bytes
/// it received were the JSON. Every path that describes a column has to agree
/// on this, `RETURNING` included.
fn reported_type_of(
    field: &crate::core::row::schema::SchemaField,
    json_columns: &[crate::core::rql::json_map::JsonColumn],
) -> DbType {
    if crate::core::rql::json_map::shadow_for(&field.name, json_columns).is_some() {
        // `jsonb`, not the `uuid` it is stored as and not `text` either. A
        // driver checks the advertised OID against the Rust type it was asked
        // for, so both of those were refused outright — most recently as "Rust
        // type Option<serde_json::Value> (as SQL type JSONB) is not compatible
        // with SQL type TEXT". The value on the wire is the document in both
        // cases; only the name was wrong.
        DbType::JSON
    } else if let (DbType::STRING, Some(crate::core::rql::type_modifier::TextTypmod::Bpchar(n))) =
        (&field.db_type, field.text_typmod())
    {
        // `character(n)`: stored without its trailing spaces, described as
        // `bpchar` with its length and formatted padded to it — the one type
        // here both the description and the value are taken from.
        DbType::bpchar(n)
    } else if let (DbType::ARRAY, Some(crate::core::rql::type_modifier::TextTypmod::Element(code))) =
        (&field.db_type, field.text_typmod())
    {
        // A typed array column (`integer[]`): described as its element
        // type's array, and its binary cells in that type's form, from this
        // one type as `character(n)` is above.
        crate::core::rql::type_modifier::described_element(code).map_or(DbType::ARRAY, DbType::ARRAYOF)
    } else {
        // `literal_type`: a `timestamp` (without time zone) column is
        // described as `timestamp` and its values formatted with no `+00`,
        // from this one type, as `DbType::TIMESTAMP` says.
        field.literal_type()
    }
}

/// A join's output columns, with shredded JSON columns advertised as `jsonb`.
///
/// `JoinPlan::output_columns` reports each item's raw stored type, and a
/// shredded JSON column is stored as the `UUID` pointing at its shadow table —
/// so a joined select advertised `uuid` and every typed client refused the
/// row, while the identical single-relation select was right. The join knows
/// which relation each item came from (`JoinSelectItem::rel` indexes
/// `JoinPlan::relations`), which is what makes the table's JSON columns
/// reachable from here.
fn join_output_columns(
    plan: &crate::core::rql::join::JoinPlan,
    database: &Arc<Database>,
) -> Vec<(String, DbType)> {
    let base = plan.output_columns();

    // Maps one projected position to the type its source column is advertised
    // as, or leaves the type alone when the position holds no column.
    let advertised_at = |position: usize, fallback: DbType| -> DbType {
        let Some(item) = plan.items.get(position) else {
            return fallback;
        };
        // An expression's type is the expression's own, worked out when it was
        // parsed; there is no source column to advertise it as — but a
        // `character(n)` value it yields is described as one, as the
        // single-relation path describes it (`expr::bpchar_width`).
        if let Some(n) = item.expr.as_ref().and_then(crate::core::rql::expr::bpchar_width) {
            return DbType::bpchar(n);
        }
        // A `timestamp` an expression yields (`ts AT TIME ZONE u.tz`) is
        // one, not a timestamptz (`JoinSelectItem::field` is marked when the
        // expression is parsed).
        if item.expr.is_some() && fallback == DbType::DATETIME && item.field.without_time_zone {
            return DbType::TIMESTAMP;
        }
        if item.scalar.is_some() || item.literal.is_some() || item.expr.is_some() {
            return fallback;
        }
        let Some(relation) = plan.relations.get(item.rel) else {
            return fallback;
        };
        match database.schema_view(&relation.table) {
            Some(table) => reported_type_of(&item.field, &table.schema().json_columns),
            // A derived table's relation is gone by the time this runs; its
            // column still says whether it is a `timestamp`, which the raw
            // stored type (`timestamptz`) does not.
            None if fallback == DbType::DATETIME && item.field.without_time_zone => DbType::TIMESTAMP,
            None => fallback,
        }
    };

    match &plan.aggregate {
        None => base
            .into_iter()
            .enumerate()
            .map(|(position, (name, ty))| (name, advertised_at(position, ty)))
            .collect(),
        // An aggregate over a join folds the *projected* rows, so a grouping
        // key's `write_order` is its position in that projection — which is
        // the index into `items` the mapping above needs.
        Some(plan_agg) => base
            .into_iter()
            .zip(plan_agg.items.iter())
            .map(|((name, ty), item)| match item {
                crate::core::rql::aggregate::SelectItem::Column { field, .. } => {
                    (name, advertised_at(field.write_order as usize, ty))
                }
                // `MIN`/`MAX` of a `character(n)` column of the projection.
                crate::core::rql::aggregate::SelectItem::Aggregate {
                    func: crate::core::rql::aggregate::AggFunc::Min | crate::core::rql::aggregate::AggFunc::Max,
                    arg: Some(field),
                    arg_expr: None,
                    ..
                } => match advertised_at(field.write_order as usize, ty.clone()) {
                    bpchar @ DbType::BPCHAR(_) => (name, bpchar),
                    _ => (name, ty),
                },
                _ => (name, ty),
            })
            .collect(),
    }
}

async fn send_query_result<S>(
    stream: &mut S,
    fields: Option<&[(String, DbType)]>,
    // Declared decimal scale per column, where one was declared.
    //
    // Carried beside the types rather than inside them: a `NUMERIC(38,16)`
    // column stores sixteen fractional digits and a `NUMERIC(10,2)` stores two,
    // and rendering either at the engine's default scale would print a number
    // that is wrong by powers of ten. `DbType` has no room to say which.
    scales: Option<&[u32]>,
    rows: &[Row],
    result_formats: &[i16],
    command_tag: &str,
    omit_description: bool,
) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    let derived: Vec<(String, DbType)>;
    let col_meta: &[(String, DbType)] = if let Some(f) = fields {
        f
    } else if let Some(first) = rows.first() {
        derived = first
            .columns
            .iter()
            .enumerate()
            .map(|(i, c)| (format!("column{}", i + 1), c.column_type.clone()))
            .collect();
        &derived
    } else {
        &[]
    };

    if !omit_description {
        send_row_description(stream, col_meta, result_formats).await?;
    }

    // Each row is encoded straight into one reused frame — cells written in
    // place, lengths patched in after — and handed over as a single write.
    let mut frame: Vec<u8> = Vec::with_capacity(256);
    for row in rows {
        // Counted here as `send_data_row` counts the rows it sends.
        #[cfg(feature = "query_stats")]
        crate::core::query_stats::note_rows(1);

        frame.clear();
        let start = wire_out::begin_message(&mut frame, b'D');
        let count: i16 = row.columns.len().try_into().unwrap_or(i16::MAX);
        frame.extend_from_slice(&count.to_be_bytes());
        for (i, col) in row.columns.iter().enumerate() {
            encode_result_cell(
                &mut frame,
                i,
                &col.column_type,
                col.data.into_slice(),
                col_meta,
                scales,
                result_formats,
            )?;
        }
        wire_out::finish_message(&mut frame, start)?;
        stream.write_all(&frame).await?;
    }

    send_command_complete(stream, command_tag).await?;
    Ok(())
}

/// One cell of a DataRow: its length, then its value in the requested format.
///
/// Shared by both result senders, so a decoded row and a serialized one
/// cannot be encoded differently.
///
/// A stored document that cannot be decoded is an error (`CellDecodeError`,
/// XX001 to the client), never a NULL: it used to be logged and sent as
/// NULL, so a damaged value read as an absent one and the statement
/// succeeded.
#[inline]
fn encode_result_cell(
    frame: &mut Vec<u8>,
    i: usize,
    stored_type: &DbType,
    data: &[u8],
    col_meta: &[(String, DbType)],
    scales: Option<&[u32]>,
    result_formats: &[i16],
) -> io::Result<()> {
    let format_code = if result_formats.is_empty() {
        0
    } else if result_formats.len() == 1 {
        result_formats[0]
    } else {
        *result_formats.get(i).unwrap_or(&0)
    };

    // The row carries the *storage* type — `BYTEA` and `ARRAY` are
    // both stored as `STRING` — so formatting follows the declared
    // type instead. `DbType::NULL` is the exception: the executor sets
    // it on the row to mark a NULL, and that must win.
    let db_type = if *stored_type == DbType::NULL {
        &DbType::NULL
    } else {
        col_meta.get(i).map(|(_, t)| t).unwrap_or(stored_type)
    };

    let scale = scales.and_then(|s| s.get(i)).copied();
    let len_at = frame.len();
    frame.extend_from_slice(&[0u8; 4]);
    // A `numeric` that carries its own display scale (an `AVG` result; see
    // `value_codec::decimal_cell_with_scale`) is written at that scale, which
    // overrides the column's, and keeps it in the binary form's `dscale`.
    let own_scale = (*db_type == DbType::DECIMAL)
        .then(|| crate::core::value_codec::split_decimal_cell(data))
        .flatten()
        .and_then(|(v, s)| s.map(|s| (v, s)));
    let present = if let Some((v, s)) = own_scale {
        if format_code == 1 {
            frame.extend_from_slice(&crate::core::value_codec::encode_pg_numeric_with_dscale(v, s));
        } else {
            crate::core::value_codec::format_decimal_scaled_into(v, s, frame);
        }
        true
    } else if format_code == 1 {
        wire_out::encode_cell_binary(db_type, data, scale, frame)
    } else {
        wire_out::encode_cell_text(db_type, data, scale, frame)
    };
    // Only a document's encoder answers "absent" for bytes that are there;
    // every other type's absent is a NULL or a width that holds no value.
    if !present && *db_type == DbType::JSONB && !data.is_empty() {
        let column = col_meta.get(i).map(|(name, _)| name.as_str()).unwrap_or("?");
        return Err(io::Error::new(io::ErrorKind::InvalidData, CellDecodeError(column.to_string())));
    }
    let len: i32 = if present {
        (frame.len() - len_at - 4).try_into().unwrap_or(i32::MAX)
    } else {
        -1
    };
    frame[len_at..len_at + 4].copy_from_slice(&len.to_be_bytes());
    Ok(())
}

/// A stored value of a result column that could not be decoded for the wire
/// (a damaged `jsonb` document). Carried inside the `io::Error` a result
/// sender returns, so the statement fails with XX001 (`data_corrupted`)
/// rather than the connection, and rather than the value going out as NULL.
#[derive(Debug)]
pub(crate) struct CellDecodeError(String);

impl std::fmt::Display for CellDecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "a stored jsonb value of column \"{}\" could not be decoded: the value is damaged", self.0)
    }
}

impl std::error::Error for CellDecodeError {}

impl CellDecodeError {
    /// The decode failure inside a sender's error, if that is what it is.
    pub(crate) fn of(e: &io::Error) -> Option<&CellDecodeError> {
        e.get_ref().and_then(|inner| inner.downcast_ref::<CellDecodeError>())
    }
}

/// How many rows a serialized engine result holds, after checking every row
/// and column length in it.
///
/// Run before anything is sent, so a damaged result fails the statement
/// cleanly instead of after a RowDescription and part of the rows have gone
/// out — the guarantee decoding the whole result up front used to give.
fn validate_serialized_rows(rows_bytes: &[u8]) -> io::Result<usize> {
    let mut count = 0usize;
    for span in crate::core::row::row::serialized_rows(rows_bytes) {
        for cell in crate::core::row::row::serialized_cells(span?)? {
            cell?;
        }
        count += 1;
    }
    Ok(count)
}

/// The columns of a set operation's first branch when it has no `FROM`
/// (`SELECT 1.5 UNION SELECT n FROM t`), read from its constants; `None`
/// otherwise. Planned as a whole, the statement read the select list up to
/// the next branch's `FROM` (`1.5 UNION SELECT n`).
fn from_less_first_branch(query: &str) -> Option<Vec<(String, DbType)>> {
    let Some(Ok(parts)) = crate::core::rql::join::split_union(query) else {
        return None;
    };
    let first = parts.branches.first()?;
    crate::core::rql::set_ops::constant_branch(first)?;
    match crate::core::rql::no_from::parse(crate::core::sql_scan::without_outer_parentheses(first)) {
        Some(Ok(select)) => Some(select.columns()),
        _ => None,
    }
}

/// The columns a serialized result goes out under: `fields` when the
/// statement has them, otherwise one per cell of the first row, named
/// `columnN` and typed as stored (no rows, no columns). Shared by the sender
/// and by the shape check, so the description compared is the one sent.
fn result_columns<'a>(
    fields: Option<std::borrow::Cow<'a, [(String, DbType)]>>,
    rows_bytes: &[u8],
) -> io::Result<std::borrow::Cow<'a, [(String, DbType)]>> {
    if let Some(f) = fields {
        return Ok(f);
    }
    let invalid = |e: io::Error| io::Error::new(io::ErrorKind::InvalidData, e.to_string());
    let mut meta = Vec::new();
    if let Some(first) = crate::core::row::row::serialized_rows(rows_bytes).next() {
        for (i, cell) in crate::core::row::row::serialized_cells(first.map_err(invalid)?)
            .map_err(invalid)?
            .enumerate()
        {
            meta.push((format!("column{}", i + 1), cell.map_err(invalid)?.column_type));
        }
    }
    Ok(std::borrow::Cow::Owned(meta))
}

/// [`send_query_result`] over the engine's serialized rows, encoding each
/// DataRow from the bytes in place.
///
/// The rows used to be decoded into a `Vec<Row>` first — a `Row` is ~1.5 KB
/// whatever it holds, so a million-row result cost ~1.5 GB of decoded copies
/// on top of the bytes they came from, only to be read once and dropped.
/// `rows_bytes` must have passed [`validate_serialized_rows`].
async fn send_serialized_query_result<S>(
    stream: &mut S,
    fields: Option<&[(String, DbType)]>,
    scales: Option<&[u32]>,
    rows_bytes: &[u8],
    result_formats: &[i16],
    command_tag: &str,
    omit_description: bool,
) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    let invalid = |e: io::Error| io::Error::new(io::ErrorKind::InvalidData, e.to_string());

    let derived: Vec<(String, DbType)>;
    let col_meta: &[(String, DbType)] = if let Some(f) = fields {
        f
    } else if let Some(first) = crate::core::row::row::serialized_rows(rows_bytes).next() {
        let mut meta = Vec::new();
        for (i, cell) in crate::core::row::row::serialized_cells(first.map_err(invalid)?)
            .map_err(invalid)?
            .enumerate()
        {
            meta.push((format!("column{}", i + 1), cell.map_err(invalid)?.column_type));
        }
        derived = meta;
        &derived
    } else {
        &[]
    };

    if !omit_description {
        send_row_description(stream, col_meta, result_formats).await?;
    }

    // Planned from the first row; every row is still checked against it.
    let fixed_shape = crate::core::row::row::serialized_rows(rows_bytes)
        .next()
        .and_then(|first| first.ok())
        .and_then(|first| fixed_rows::FixedRowShape::plan(first, col_meta, result_formats));

    let mut frame: Vec<u8> = Vec::with_capacity(256);
    for (sent, span) in crate::core::row::row::serialized_rows(rows_bytes).enumerate() {
        #[cfg(feature = "query_stats")]
        crate::core::query_stats::note_rows(1);

        // A buffered write completes without suspending, so a large result
        // could be encoded start to finish without giving the worker thread
        // back. One yield per 4096 rows lets the tasks queued behind it run.
        if sent % 4096 == 4095 && crate::core::processor::concurrent_processor::latency_guards_on() {
            tokio::task::yield_now().await;
        }

        // Rows gather in `frame` and go to the stream a batch at a time:
        // one write a row was a `write_all` future and a pass through every
        // layer of the stream for each, for bytes that only move to the
        // stream's own buffer.
        if frame.len() >= ROW_BATCH_BYTES {
            stream.write_all(&frame).await?;
            frame.clear();
        }
        let span = span.map_err(invalid)?;
        // All fixed-width numbers in binary, no NULL: one permute or one
        // MOVBE a value instead of a dispatch a cell. See `fixed_rows`.
        if let Some(shape) = fixed_shape.as_ref() {
            if shape.encode(span, &mut frame) {
                continue;
            }
        }
        let start = wire_out::begin_message(&mut frame, b'D');
        // The column count is not in the row's header, so it is patched in
        // once the cells are written.
        let count_at = frame.len();
        frame.extend_from_slice(&[0u8; 2]);
        let mut columns = 0usize;
        for (i, cell) in crate::core::row::row::serialized_cells(span)
            .map_err(invalid)?
            .enumerate()
        {
            let cell = cell.map_err(invalid)?;
            encode_result_cell(
                &mut frame,
                i,
                &cell.column_type,
                cell.data,
                col_meta,
                scales,
                result_formats,
            )?;
            columns += 1;
        }
        let count: i16 = columns.try_into().unwrap_or(i16::MAX);
        frame[count_at..count_at + 2].copy_from_slice(&count.to_be_bytes());
        wire_out::finish_message(&mut frame, start)?;
    }
    if !frame.is_empty() {
        stream.write_all(&frame).await?;
    }

    send_command_complete(stream, command_tag).await?;
    Ok(())
}

/// How many bytes of DataRows [`send_serialized_query_result`] gathers
/// before it writes them to the stream.
const ROW_BATCH_BYTES: usize = 16 * 1024;

#[cfg(test)]
mod serialized_result_tests {
    //! The serialized-row sender against the decoded-row one it replaced on
    //! the query path: same rows, same bytes on the wire, for every shape the
    //! encoder branches on — NULL markers, declared types that differ from the
    //! stored ones, NUMERIC scales by slot, text/binary/mixed formats, derived
    //! column names, and rows of different widths.
    use super::*;
    use crate::core::row::row::{Column, rows_into_vec};
    use crate::memory_pool::MEMORY_POOL;

    fn cell(schema_id: u64, ty: DbType, bytes: &[u8]) -> Column {
        let mut data = MEMORY_POOL.acquire(bytes.len());
        if !bytes.is_empty() {
            data.into_slice_mut().copy_from_slice(bytes);
        }
        Column {
            schema_id: crate::core::row::row::schema_id_of(schema_id),
            data,
            column_type: ty,
        }
    }

    fn rows() -> Vec<Row> {
        let mut out = Vec::new();
        for i in 0..40i64 {
            let mut columns = crate::core::row::row::RowColumns::new();
            columns.push(cell(0, DbType::I64, &(i * 1_000_003 - 7).to_le_bytes()));
            columns.push(if i % 5 == 0 {
                cell(1, DbType::NULL, &[])
            } else {
                cell(1, DbType::STRING, format!("text {i} 'q' ü").as_bytes())
            });
            columns.push(cell(2, DbType::DECIMAL, &((i as i128 - 20) * 123_456_789).to_le_bytes()));
            columns.push(cell(3, DbType::F64, &[f64::NAN, -0.0, 1.5, f64::INFINITY][i as usize % 4].to_le_bytes()));
            // Stored as text, declared BYTEA.
            columns.push(cell(4, DbType::STRING, &[0u8, 1, 0xff, i as u8]));
            columns.push(cell(5, DbType::DATETIME, &(i * 86_400_000_000).to_le_bytes()));
            columns.push(cell(6, DbType::BOOL, &[(i % 2) as u8]));
            if i % 7 == 3 {
                // A row narrower than the description.
                columns.truncate(4);
            }
            out.push(Row {
                position: 0,
                columns,
                length: 0,
            });
        }
        out
    }

    async fn both(
        rows: &[Row],
        fields: Option<&[(String, DbType)]>,
        scales: Option<&[u32]>,
        formats: &[i16],
        omit: bool,
    ) -> (Vec<u8>, Vec<u8>) {
        let bytes = rows_into_vec(rows.to_vec());
        let decoded = crate::core::row::row::vec_into_rows(&bytes).unwrap();
        let mut old = Vec::new();
        send_query_result(&mut old, fields, scales, &decoded, formats, "SELECT x", omit)
            .await
            .unwrap();
        assert_eq!(validate_serialized_rows(&bytes).unwrap(), rows.len());
        let mut new = Vec::new();
        send_serialized_query_result(&mut new, fields, scales, &bytes, formats, "SELECT x", omit)
            .await
            .unwrap();
        (old, new)
    }

    #[tokio::test]
    async fn serialized_rows_go_out_byte_identical() {
        let fields: Vec<(String, DbType)> = [
            ("id", DbType::I64),
            ("t", DbType::STRING),
            ("n", DbType::DECIMAL),
            ("f", DbType::F64),
            ("b", DbType::BYTEA),
            ("ts", DbType::DATETIME),
            ("ok", DbType::BOOL),
        ]
        .into_iter()
        .map(|(n, t)| (n.to_string(), t))
        .collect();
        let scale_sets: [Option<Vec<u32>>; 3] = [None, Some(vec![0, 0, 2, 0, 0, 0, 0]), Some(vec![0, 0, 16])];
        let format_sets: [&[i16]; 4] = [&[], &[0], &[1], &[0, 1, 1, 0, 1, 0, 1]];
        let all = rows();
        let mut compared = 0;
        for subset in [&all[..0], &all[..1], &all[..]] {
            for fields in [Some(fields.as_slice()), None] {
                for scales in &scale_sets {
                    for formats in format_sets {
                        for omit in [false, true] {
                            let (old, new) =
                                both(subset, fields, scales.as_deref(), formats, omit).await;
                            assert_eq!(
                                old,
                                new,
                                "rows {} fields {} scales {:?} formats {:?} omit {}",
                                subset.len(),
                                fields.is_some(),
                                scales,
                                formats,
                                omit
                            );
                            compared += 1;
                        }
                    }
                }
            }
        }
        assert_eq!(compared, 3 * 2 * 3 * 4 * 2);
    }

    #[test]
    fn a_damaged_result_is_refused_before_anything_is_sent() {
        let bytes = rows_into_vec(rows());
        assert!(validate_serialized_rows(&bytes[..bytes.len() - 2]).is_err());
        // A column length that runs past its row.
        let mut bad = bytes.clone();
        let header = if cfg!(feature = "enable_long_row") { 8 } else { 4 };
        bad[header..header + 8].copy_from_slice(&u64::MAX.to_le_bytes());
        assert!(validate_serialized_rows(&bad).is_err());
    }
}

/// A stored array (elements as text) in the binary form of an array of the
/// element type `code` names: each element read as that type
/// (`value_codec::encode_element`) and sent in its binary form, under its
/// OID. An element that does not read as the type (none can: a typed
/// column's elements are held to it as they are written) sends the array as
/// `text[]`'s instead.
pub(crate) fn typed_array_binary(bytes: &[u8], code: u8) -> Vec<u8> {
    let element = DbType::from_byte(code);
    let Some((_, dims, elements)) = crate::core::value_codec::decode_array_dims(bytes) else {
        return crate::core::value_codec::as_text_array(bytes);
    };
    let mut binary: Vec<Option<Vec<u8>>> = Vec::with_capacity(elements.len());
    for e in &elements {
        match e {
            None => binary.push(None),
            Some(text) => {
                let converted = std::str::from_utf8(text)
                    .ok()
                    .and_then(|t| Some((t, crate::core::value_codec::encode_element(&element, t)?)))
                    .map(|(t, engine)| match element {
                        // A `numeric` element keeps the places it was written
                        // with (`1.50`), as its text form does: a cell carrying
                        // its own display scale.
                        DbType::DECIMAL => numeric_element_cell(t, engine),
                        _ => engine,
                    })
                    .and_then(|engine| format_column_binary(element.clone(), &engine, None));
                match converted {
                    Some(b) => binary.push(Some(b)),
                    None => return crate::core::value_codec::as_text_array(bytes),
                }
            }
        }
    }
    crate::core::value_codec::build_array_dims(element.pg_oid() as i32, &dims, binary.iter().map(|e| e.as_deref()))
}

/// A `numeric` element's cell at the places its text shows (`1.50` at two),
/// from the engine-scale cell `engine` it was read into.
fn numeric_element_cell(text: &str, engine: Vec<u8>) -> Vec<u8> {
    let places = match text.trim().split_once('.') {
        Some((_, frac)) if !text.contains(['e', 'E']) => frac.len() as u32,
        _ => 0,
    };
    let engine_scale = crate::core::value_codec::DECIMAL_SCALE;
    match crate::core::value_codec::split_decimal_cell(&engine) {
        Some((v, None)) if places <= engine_scale => {
            crate::core::value_codec::decimal_cell_with_scale(v / 10i128.pow(engine_scale - places), places)
        }
        _ => engine,
    }
}

fn format_column_binary(db_type: DbType, bytes: &[u8], scale: Option<u32>) -> Option<Vec<u8>> {
    if matches!(db_type, DbType::NULL | DbType::START | DbType::END) {
        return None;
    }

    match db_type {
        // `bpcharsend`: the padded text, as the text form shows it.
        DbType::BPCHAR(n) => Some(
            crate::core::rql::type_modifier::pad_to(&String::from_utf8_lossy(bytes), u32::from(n))
                .into_owned()
                .into_bytes(),
        ),
        // `jsonb`'s binary form is a one-byte format version followed by the
        // document text. Sent as bare text it reached the client as
        // "unsupported JSONB format version 0" — the first character of the
        // document was being read as the version.
        DbType::JSON => {
            let mut out = Vec::with_capacity(bytes.len() + 1);
            out.push(1u8);
            out.extend_from_slice(bytes);
            Some(out)
        }
        // The same wire form, from the stored bytes rather than from a
        // document that was rebuilt out of a shadow table.
        DbType::JSONB => {
            if bytes.is_empty() {
                return None;
            }
            let mut out = Vec::with_capacity(bytes.len() + 1);
            out.push(1u8);
            crate::core::jsonb::render_text_into(bytes, &mut out).ok()?;
            Some(out)
        }
        // `int2` on the wire. An `I8` is signed: `bytes[0] as i16` zero-extended
        // it, so -1 reached a binary client as 255 while the text path said -1.
        DbType::I8 => {
            if bytes.len() == 1 {
                Some(i16::from(bytes[0] as i8).to_be_bytes().to_vec())
            } else {
                None
            }
        }
        // The unsigned widths are advertised as `int8`, so they go out as
        // eight bytes; at their own width a binary client refused them.
        DbType::U8 | DbType::U16 | DbType::U32 => {
            if matches!(bytes.len(), 1 | 2 | 4) {
                let mut le = [0u8; 8];
                le[..bytes.len()].copy_from_slice(bytes);
                Some(u64::from_le_bytes(le).to_be_bytes().to_vec())
            } else {
                None
            }
        }
        DbType::I16 => {
            if bytes.len() == 2 {
                let mut arr = [0u8; 2];
                arr.copy_from_slice(bytes);
                let val = u16::from_le_bytes(arr);
                Some(val.to_be_bytes().to_vec())
            } else {
                None
            }
        }
        DbType::I32 => {
            if bytes.len() == 4 {
                let mut arr = [0u8; 4];
                arr.copy_from_slice(bytes);
                let val = u32::from_le_bytes(arr);
                Some(val.to_be_bytes().to_vec())
            } else {
                None
            }
        }
        DbType::I64 => {
            if bytes.len() == 8 {
                let mut arr = [0u8; 8];
                arr.copy_from_slice(bytes);
                let val = u64::from_le_bytes(arr);
                Some(val.to_be_bytes().to_vec())
            } else {
                None
            }
        }
        // Advertised as `numeric` (`DbType::pg_oid`): integers wider than
        // `bigint`, at scale 0. Sent as an 8-byte `int8`, a `UBIGINT` above
        // `i64::MAX` decoded as negative; a `HUGEINT` went out as text.
        DbType::U64 | DbType::I128 | DbType::U128 => wide_integer_numeric(db_type, bytes),
        DbType::F32 => {
            if bytes.len() == 4 {
                let mut arr = [0u8; 4];
                arr.copy_from_slice(bytes);
                let val = u32::from_le_bytes(arr);
                Some(val.to_be_bytes().to_vec())
            } else {
                None
            }
        }
        DbType::F64 => {
            if bytes.len() == 8 {
                let mut arr = [0u8; 8];
                arr.copy_from_slice(bytes);
                let val = u64::from_le_bytes(arr);
                Some(val.to_be_bytes().to_vec())
            } else {
                None
            }
        }
        DbType::BOOL => {
            if !bytes.is_empty() {
                Some(vec![if bytes[0] != 0 { 1 } else { 0 }])
            } else {
                Some(vec![0])
            }
        }
        DbType::STRING | DbType::UNKNOWN => Some(bytes.to_vec()),
        // Both are stored in the representation Postgres uses on the wire, so
        // the binary form is the stored bytes unchanged.
        // Both are stored in the representation Postgres uses on the wire, so
        // the binary form is the stored bytes unchanged.
        DbType::BYTEA => Some(bytes.to_vec()),
        // Advertised as `text[]`, and every element is kept as text, so the
        // binary form is the stored bytes under the text OID: a typed
        // column's array carries its element type's OID
        // (`value_codec::hold_array_elements`), which over text elements
        // a client would decode as that type's binary form.
        DbType::ARRAY => Some(crate::core::value_codec::as_text_array(bytes)),
        // A typed array column, described as its element type's array
        // (`integer[]`): each element in that type's binary form.
        DbType::ARRAYOF(code) => Some(typed_array_binary(bytes, code)),
        // Postgres sends a UUID as its 16 raw octets, which is exactly how it
        // is stored.
        DbType::UUID => {
            if bytes.len() == crate::core::value_codec::UUID_LEN {
                Some(bytes.to_vec())
            } else {
                None
            }
        }
        // Binary `numeric` is a base-10000 digit string, not a machine integer.
        DbType::DECIMAL => {
            // A value carrying its own display scale (an `AVG` result).
            if let Some((v, Some(own))) = crate::core::value_codec::split_decimal_cell(bytes) {
                return Some(crate::core::value_codec::encode_pg_numeric_with_dscale(v, own));
            }
            if bytes.len() == 16 {
                let mut arr = [0u8; 16];
                arr.copy_from_slice(bytes);
                // The column's declared scale, not the engine default: a
                // `NUMERIC(p, s)` column stores its values scaled by its own
                // `s`, and dividing by the default here sent the value off by
                // a power of ten. The text renderer beside this one was
                // already given the scale, which is why the same query
                // answered differently over the two protocols.
                // Shown at it, as the text form shows it (`12.50`).
                Some(match scale {
                    Some(scale) => crate::core::value_codec::encode_pg_numeric_with_dscale(i128::from_le_bytes(arr), scale),
                    None => crate::core::value_codec::encode_pg_numeric_scaled(
                        i128::from_le_bytes(arr),
                        crate::core::value_codec::DECIMAL_SCALE,
                    ),
                })
            } else {
                None
            }
        }
        // Binary `timestamptz` counts microseconds from 2000-01-01, big-endian;
        // a `timestamp`'s are the same, the session being UTC.
        DbType::DATETIME | DbType::TIMESTAMP => {
            if bytes.len() == 8 {
                let mut arr = [0u8; 8];
                arr.copy_from_slice(bytes);
                let us = i64::from_le_bytes(arr);
                // Wrapping, as release builds always did; a debug build
                // panicked on a value within 2^63 µs of the bottom.
                Some(
                    us.wrapping_sub(crate::core::value_codec::PG_EPOCH_OFFSET_US)
                        .to_be_bytes()
                        .to_vec(),
                )
            } else {
                None
            }
        }
        // A legacy `CHAR` cell is the value's UTF-8, zero-padded to four
        // bytes (`value_codec::legacy_char_text`). Read as a code point, `'é'`
        // went out as `'꧃'`.
        DbType::CHAR => Some(crate::core::value_codec::legacy_char_display(bytes).as_bytes().to_vec()),
        // `inet`'s binary form: family (2 = IPv4, 3 = IPv6), prefix bits, the
        // is-cidr flag, the address length, the address. It fell through to
        // the catch-all below, which sent the *text* rendering to a client
        // that asked for binary, and tokio-postgres failed to deserialise it.
        // Stored as family (4/6), sixteen address bytes, prefix.
        // A `cidr`'s is the same with the flag set.
        DbType::INET | DbType::CIDR => {
            if bytes.len() != crate::core::value_codec::INET_LEN {
                return None;
            }
            let cidr = db_type == DbType::CIDR;
            let (family, len) = match bytes[0] {
                4 => (2u8, 4usize),
                6 => (3u8, 16usize),
                _ => return None,
            };
            let mut out = Vec::with_capacity(4 + len);
            out.extend_from_slice(&[family, bytes[17], cidr as u8, len as u8]);
            out.extend_from_slice(&bytes[1..1 + len]);
            Some(out)
        }
        // Stored in PostgreSQL's binary layout already, so the binary result is
        // the stored bytes. Falling through to the catch-all below would have
        // sent the *text* rendering to a client that asked for binary — the
        // shape of bug that makes a value arrive wrong rather than make the
        // query fail.
        DbType::INTERVAL
        | DbType::MACADDR
        | DbType::MACADDR8
        | DbType::BIT
        | DbType::VARBIT
        | DbType::DATE
        | DbType::TIME
        | DbType::TIMETZ
        | DbType::POINT
        | DbType::LINE
        | DbType::LSEG
        | DbType::BOX
        | DbType::PATH
        | DbType::VECTOR
        | DbType::HALFVEC
        | DbType::SPARSEVEC
        | DbType::POLYGON
        | DbType::CIRCLE
        | DbType::INT4RANGE
        | DbType::INT8RANGE
        | DbType::NUMRANGE
        | DbType::TSRANGE
        | DbType::TSTZRANGE
        | DbType::DATERANGE => Some(bytes.to_vec()),
        // `tsvectorsend`'s layout, from the canonical text it is stored as.
        DbType::TSVECTOR => Some(crate::core::text_search::tsvector_to_wire(std::str::from_utf8(bytes).ok()?)),
        _ => format_column_text(db_type, bytes).map(|s| s.into_bytes()),
    }
}

fn format_column_text(db_type: DbType, bytes: &[u8]) -> Option<String> {
    format_column_text_scaled(db_type, bytes, None)
}

/// A `UBIGINT`, `HUGEINT` or `UHUGEINT` value as binary `numeric` at scale 0.
///
/// Read through the text renderer, so the two formats cannot disagree about
/// which number the bytes hold (a value stored as decimal text included).
fn wide_integer_numeric(db_type: DbType, bytes: &[u8]) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(8 + 2 * 10);
    match (&db_type, bytes.len()) {
        (DbType::U64, 8) => crate::core::value_codec::encode_pg_numeric_u128_into(
            u64::from_le_bytes(bytes.try_into().ok()?) as u128,
            &mut out,
        ),
        (DbType::U128, 16) => crate::core::value_codec::encode_pg_numeric_u128_into(
            u128::from_le_bytes(bytes.try_into().ok()?),
            &mut out,
        ),
        (DbType::I128, 16) => crate::core::value_codec::encode_pg_numeric_i128_into(
            i128::from_le_bytes(bytes.try_into().ok()?),
            &mut out,
        ),
        _ => {
            let text = format_column_text(db_type, bytes)?;
            if text.starts_with('-') {
                crate::core::value_codec::encode_pg_numeric_i128_into(text.parse().ok()?, &mut out);
            } else {
                crate::core::value_codec::encode_pg_numeric_u128_into(text.parse().ok()?, &mut out);
            }
        }
    }
    Some(out)
}

/// `String::from_utf8_lossy(bytes).to_string()`, with one copy instead of
/// three when the bytes are valid UTF-8.
fn text_from_bytes(bytes: &[u8]) -> String {
    match std::str::from_utf8(bytes) {
        Ok(text) => text.to_owned(),
        Err(_) => String::from_utf8_lossy(bytes).into_owned(),
    }
}

/// The declared decimal scale of each `RETURNING` item of a write, for every
/// reader of its rows: the client's, and a data-modifying CTE's relation,
/// which read 7.25 in a `NUMERIC(12,2)` column as 0.000000725 without it.
pub(crate) fn purpose_returning_scales(
    database: &Arc<Database>,
    purpose: &QueryPurpose,
) -> Option<Vec<u32>> {
    match purpose {
        QueryPurpose::UpdateRow(sql) | QueryPurpose::DeleteRow(sql) => {
            let skip = if matches!(purpose, QueryPurpose::UpdateRow(_)) { 1 } else { 2 };
            let name = sql.split_whitespace().nth(skip).unwrap_or("").trim_matches('"').to_string();
            returning_scales(database, &name, sql)
        }
        QueryPurpose::InsertRow(ir) => returning_scales(database, &ir.table_name, &ir.query),
        _ => None,
    }
}

/// The declared decimal scale of each `RETURNING` item, when the table has any
/// `NUMERIC(p, s)` column. A computed item is evaluated at the engine scale.
fn returning_scales(database: &Arc<Database>, table: &str, sql: &str) -> Option<Vec<u32>> {
    let fields = database.schema_view(table).and_then(|t| {
        (!t.schema().type_modifiers.is_empty()).then(|| t.schema().fields.clone())
    })?;
    let items = crate::core::rql::lexer_ir::returning_items(sql, &fields)?.ok()?;
    let engine = crate::core::value_codec::DECIMAL_SCALE;
    Some(
        items
            .iter()
            .map(|item| match item {
                crate::core::rql::lexer_ir::ReturningItem::Column(field) => field.scale.unwrap_or(engine),
                crate::core::rql::lexer_ir::ReturningItem::Computed { .. } => engine,
            })
            .collect(),
    )
}

/// Renders a value, honouring a column's declared decimal scale.
pub(crate) fn format_column_text_scaled(db_type: DbType, bytes: &[u8], scale: Option<u32>) -> Option<String> {
    // A value carrying its own display scale (an `AVG` result) wins over the
    // column's.
    if db_type == DbType::DECIMAL {
        if let Some((v, Some(own))) = crate::core::value_codec::split_decimal_cell(bytes) {
            return Some(crate::core::value_codec::format_decimal_scaled(v, own));
        }
    }
    if let (DbType::DECIMAL, Some(scale)) = (&db_type, scale) {
        if bytes.len() == 16 {
            let mut arr = [0u8; 16];
            arr.copy_from_slice(bytes);
            return Some(crate::core::value_codec::format_decimal_scaled(
                i128::from_le_bytes(arr),
                scale,
            ));
        }
    }
    format_column_text_inner(db_type, bytes)
}

fn format_column_text_inner(db_type: DbType, bytes: &[u8]) -> Option<String> {
    // NULL-like logical types: no value to send.
    if matches!(db_type, DbType::NULL | DbType::START | DbType::END) {
        return None;
    }

    trace!(
        "Formatting column of type {:?} with bytes: {:?}",
        db_type, bytes
    );

    // Some older/alternate paths may store fixed-width numeric types as ASCII decimal
    // bytes (optionally NUL-padded). When pgwire formats these as binary little-endian
    // integers, the result looks like a huge, incorrect number (e.g. "200000" -> 0x323030303030).
    // Detect this shape and fall back to returning the decimal string.
    /// Reads a value stored as decimal text rather than encoded.
    ///
    /// **Only consulted when the byte width does not match the column's type.**
    /// Consulting it first meant any integer whose little-endian bytes happened
    /// to be ASCII digits was rendered as those digits: `48` came back as `0`,
    /// `57` as `9`, and `13616` as `05` — a wrong value reported as success, on
    /// the most-travelled path in the engine.
    fn ascii_decimal(bytes: &[u8]) -> Option<&str> {
        if bytes.is_empty() {
            return None;
        }

        // Trim trailing NULs (common with fixed-width fields).
        let mut end = bytes.len();
        while end > 0 && bytes[end - 1] == 0 {
            end -= 1;
        }
        if end == 0 {
            return None;
        }
        let trimmed = &bytes[..end];
        if trimmed.iter().all(|b| b.is_ascii_digit()) {
            std::str::from_utf8(trimmed).ok()
        } else {
            None
        }
    }

    // Helper specifically per width because of Rust type system.
    fn le_i8(bytes: &[u8]) -> Option<i8> {
        if bytes.len() != 1 {
            return None;
        }
        Some(i8::from_le_bytes([bytes[0]]))
    }
    fn le_u8(bytes: &[u8]) -> Option<u8> {
        if bytes.len() != 1 {
            return None;
        }
        Some(u8::from_le_bytes([bytes[0]]))
    }
    fn le_i16(bytes: &[u8]) -> Option<i16> {
        if bytes.len() != 2 {
            return None;
        }
        let mut arr = [0u8; 2];
        arr.copy_from_slice(&bytes[..2]);
        Some(i16::from_le_bytes(arr))
    }
    fn le_u16(bytes: &[u8]) -> Option<u16> {
        if bytes.len() != 2 {
            return None;
        }
        let mut arr = [0u8; 2];
        arr.copy_from_slice(&bytes[..2]);
        Some(u16::from_le_bytes(arr))
    }
    fn le_i32(bytes: &[u8]) -> Option<i32> {
        if bytes.len() != 4 {
            return None;
        }
        let mut arr = [0u8; 4];
        arr.copy_from_slice(&bytes[..4]);
        Some(i32::from_le_bytes(arr))
    }
    fn le_u32(bytes: &[u8]) -> Option<u32> {
        if bytes.len() != 4 {
            return None;
        }
        let mut arr = [0u8; 4];
        arr.copy_from_slice(&bytes[..4]);
        Some(u32::from_le_bytes(arr))
    }
    fn le_i64(bytes: &[u8]) -> Option<i64> {
        if bytes.len() != 8 {
            return None;
        }
        let mut arr = [0u8; 8];
        arr.copy_from_slice(&bytes[..8]);
        Some(i64::from_le_bytes(arr))
    }
    fn le_u64(bytes: &[u8]) -> Option<u64> {
        if bytes.len() != 8 {
            return None;
        }
        let mut arr = [0u8; 8];
        arr.copy_from_slice(&bytes[..8]);
        Some(u64::from_le_bytes(arr))
    }
    fn le_i128(bytes: &[u8]) -> Option<i128> {
        if bytes.len() != 16 {
            return None;
        }
        let mut arr = [0u8; 16];
        arr.copy_from_slice(&bytes[..16]);
        Some(i128::from_le_bytes(arr))
    }
    fn le_u128(bytes: &[u8]) -> Option<u128> {
        if bytes.len() != 16 {
            return None;
        }
        let mut arr = [0u8; 16];
        arr.copy_from_slice(&bytes[..16]);
        Some(u128::from_le_bytes(arr))
    }

    let s = match db_type {
        // `JSON` renders as text: by the time a value reaches here the document
        // has already been rebuilt from its shadow table, so the bytes are the
        // JSON itself. The type exists to change what the column is *called* on
        // the wire, not how it is written.
        // A `tsvector` is stored as its canonical text.
        DbType::STRING | DbType::UNKNOWN | DbType::JSON | DbType::JSONTEXT | DbType::TSVECTOR => {
            // Treat as UTF-8 text. Valid text — nearly always — is one
            // validating pass and one copy; only invalid bytes take the lossy
            // path and its replacement characters.
            text_from_bytes(bytes)
        }
        // A `character(n)` value is stored without its trailing spaces and
        // shown blank-padded to its length, as PostgreSQL shows it.
        DbType::BPCHAR(n) => crate::core::rql::type_modifier::pad_to(&text_from_bytes(bytes), u32::from(n)).into_owned(),

        // A stored document, rendered back to the JSON text a client expects.
        // An empty slot is a NULL that reached here as bytes rather than
        // through the companion column, and prints as nothing.
        DbType::JSONB => {
            if bytes.is_empty() {
                String::new()
            } else {
                let mut out = Vec::with_capacity(bytes.len());
                match crate::core::jsonb::render_text_into(bytes, &mut out) {
                    Ok(()) => String::from_utf8(out).ok()?,
                    // Refused rather than shown as mojibake: a column holding
                    // something that is not a document is a bug worth seeing.
                    Err(e) => {
                        log::error!("a JSONB value could not be decoded: {}", e);
                        return None;
                    }
                }
            }
        }

        DbType::DATETIME | DbType::TIMESTAMP => {
            // 8-byte LE microseconds since the Unix epoch. The server reports
            // TimeZone=UTC at startup, so a `timestamptz`'s offset is always
            // +00; a `timestamp` has none, and PostgreSQL shows it bare.
            let Some(us) = le_i64(bytes) else { return None };
            let mut out = Vec::with_capacity(29);
            crate::core::value_codec::format_timestamp_us_into(us, &mut out);
            if db_type == DbType::DATETIME {
                out.extend_from_slice(b"+00");
            }
            String::from_utf8(out).ok()?
        }

        DbType::UUID => {
            if bytes.len() != crate::core::value_codec::UUID_LEN {
                return None;
            }
            crate::core::value_codec::format_uuid(bytes)
        }

        DbType::CIDR => match crate::core::value_codec::format_cidr(bytes) {
            Some(s) => s,
            None => return None,
        },
        DbType::INET => match crate::core::value_codec::format_inet(bytes) {
            Some(s) => s,
            None => return None,
        },

        DbType::BYTEA => crate::core::value_codec::format_bytea(bytes),

        DbType::ARRAY | DbType::ARRAYOF(_) => match crate::core::value_codec::format_array(bytes) {
            Some(s) => s,
            None => return None,
        },

        DbType::DECIMAL => match crate::core::value_codec::split_decimal_cell(bytes) {
            Some((v, Some(own))) => crate::core::value_codec::format_decimal_scaled(v, own),
            _ => {
                let Some(v) = le_i128(bytes) else { return None };
                crate::core::value_codec::format_decimal(v)
            }
        },

        DbType::BOOL => {
            // Postgres canonical text is 't' or 'f'.
            let is_true = bytes.first().copied().unwrap_or(0) != 0;
            if is_true {
                "t".to_string()
            } else {
                "f".to_string()
            }
        }

        // The value's UTF-8, zero-padded to four bytes, as every build
        // stored it (`value_codec::legacy_char_text`). Read as a little-endian
        // code point, `'é'` came back as `'꧃'` and `'€'` as `11305698`.
        DbType::CHAR => crate::core::value_codec::legacy_char_display(bytes).to_string(),

        DbType::I8 => {
            // The declared width decides, not what the bytes look like.
            // Trying `ascii_decimal` first rendered any integer whose
            // little-endian bytes happened to be ASCII digits as text:
            // 48 came back as "0", 57 as "9", 13616 as "05". The
            // ASCII form is only consulted when the width does not
            // match the type, which is how a value stored as text
            // rather than encoded is recognised.
            if bytes.len() == 1 {
                match le_i8(bytes) {
                    Some(v) => v.to_string(),
                    None => return None,
                }
            } else if let Some(s) = ascii_decimal(bytes) {
                s.to_string()
            } else if let Some(v) = le_i8(bytes) {
                v.to_string()
            } else {
                return None;
            }
        }
        DbType::I16 => {
            // The declared width decides, not what the bytes look like.
            // Trying `ascii_decimal` first rendered any integer whose
            // little-endian bytes happened to be ASCII digits as text:
            // 48 came back as "0", 57 as "9", 13616 as "05". The
            // ASCII form is only consulted when the width does not
            // match the type, which is how a value stored as text
            // rather than encoded is recognised.
            if bytes.len() == 2 {
                match le_i16(bytes) {
                    Some(v) => v.to_string(),
                    None => return None,
                }
            } else if let Some(s) = ascii_decimal(bytes) {
                s.to_string()
            } else if let Some(v) = le_i16(bytes) {
                v.to_string()
            } else {
                return None;
            }
        }
        DbType::I32 => {
            // The declared width decides, not what the bytes look like.
            // Trying `ascii_decimal` first rendered any integer whose
            // little-endian bytes happened to be ASCII digits as text:
            // 48 came back as "0", 57 as "9", 13616 as "05". The
            // ASCII form is only consulted when the width does not
            // match the type, which is how a value stored as text
            // rather than encoded is recognised.
            if bytes.len() == 4 {
                match le_i32(bytes) {
                    Some(v) => v.to_string(),
                    None => return None,
                }
            } else if let Some(s) = ascii_decimal(bytes) {
                s.to_string()
            } else if let Some(v) = le_i32(bytes) {
                v.to_string()
            } else {
                return None;
            }
        }
        DbType::I64 => {
            // The declared width decides, not what the bytes look like.
            // Trying `ascii_decimal` first rendered any integer whose
            // little-endian bytes happened to be ASCII digits as text:
            // 48 came back as "0", 57 as "9", 13616 as "05". The
            // ASCII form is only consulted when the width does not
            // match the type, which is how a value stored as text
            // rather than encoded is recognised.
            if bytes.len() == 8 {
                match le_i64(bytes) {
                    Some(v) => v.to_string(),
                    None => return None,
                }
            } else if let Some(s) = ascii_decimal(bytes) {
                s.to_string()
            } else if let Some(v) = le_i64(bytes) {
                v.to_string()
            } else {
                return None;
            }
        }
        DbType::I128 => {
            // Width first, as for `U64`: sixteen bytes that happen to be
            // ASCII digits are still a binary `i128`.
            if let Some(v) = le_i128(bytes) {
                v.to_string()
            } else if let Some(s) = ascii_decimal(bytes) {
                s.to_string()
            } else {
                return None;
            }
        }

        DbType::U8 => {
            // The declared width decides, not what the bytes look like.
            // Trying `ascii_decimal` first rendered any integer whose
            // little-endian bytes happened to be ASCII digits as text:
            // 48 came back as "0", 57 as "9", 13616 as "05". The
            // ASCII form is only consulted when the width does not
            // match the type, which is how a value stored as text
            // rather than encoded is recognised.
            if bytes.len() == 1 {
                match le_u8(bytes) {
                    Some(v) => v.to_string(),
                    None => return None,
                }
            } else if let Some(s) = ascii_decimal(bytes) {
                s.to_string()
            } else if let Some(v) = le_u8(bytes) {
                v.to_string()
            } else {
                return None;
            }
        }
        DbType::U16 => {
            // The declared width decides, not what the bytes look like.
            // Trying `ascii_decimal` first rendered any integer whose
            // little-endian bytes happened to be ASCII digits as text:
            // 48 came back as "0", 57 as "9", 13616 as "05". The
            // ASCII form is only consulted when the width does not
            // match the type, which is how a value stored as text
            // rather than encoded is recognised.
            if bytes.len() == 2 {
                match le_u16(bytes) {
                    Some(v) => v.to_string(),
                    None => return None,
                }
            } else if let Some(s) = ascii_decimal(bytes) {
                s.to_string()
            } else if let Some(v) = le_u16(bytes) {
                v.to_string()
            } else {
                return None;
            }
        }
        DbType::U32 => {
            // The declared width decides, not what the bytes look like.
            // Trying `ascii_decimal` first rendered any integer whose
            // little-endian bytes happened to be ASCII digits as text:
            // 48 came back as "0", 57 as "9", 13616 as "05". The
            // ASCII form is only consulted when the width does not
            // match the type, which is how a value stored as text
            // rather than encoded is recognised.
            if bytes.len() == 4 {
                match le_u32(bytes) {
                    Some(v) => v.to_string(),
                    None => return None,
                }
            } else if let Some(s) = ascii_decimal(bytes) {
                s.to_string()
            } else if let Some(v) = le_u32(bytes) {
                v.to_string()
            } else {
                return None;
            }
        }
        DbType::U64 => {
            // The declared width decides, not what the bytes look like.
            // Trying `ascii_decimal` first rendered any integer whose
            // little-endian bytes happened to be ASCII digits as text:
            // 48 came back as "0", 57 as "9", 13616 as "05". The
            // ASCII form is only consulted when the width does not
            // match the type, which is how a value stored as text
            // rather than encoded is recognised.
            if bytes.len() == 8 {
                match le_u64(bytes) {
                    Some(v) => v.to_string(),
                    None => return None,
                }
            } else if let Some(s) = ascii_decimal(bytes) {
                s.to_string()
            } else if let Some(v) = le_u64(bytes) {
                v.to_string()
            } else {
                return None;
            }
        }
        DbType::U128 => {
            if let Some(v) = le_u128(bytes) {
                v.to_string()
            } else if let Some(s) = ascii_decimal(bytes) {
                s.to_string()
            } else {
                return None;
            }
        }

        DbType::F32 => {
            // Floats are usually binary; if that fails, try ASCII.
            if bytes.len() == 4 {
                let mut arr = [0u8; 4];
                arr.copy_from_slice(&bytes[..4]);
                // Formatted as an `f32`, not widened first: `1.1f32` as an
                // `f64` prints as 1.100000023841858, which is the same value
                // and a different number as far as anyone reading it is
                // concerned.
                format_float_32(f32::from_le_bytes(arr))
            } else if let Ok(text) = std::str::from_utf8(bytes) {
                text.to_string()
            } else {
                return None;
            }
        }
        DbType::F64 => {
            if bytes.len() == 8 {
                let mut arr = [0u8; 8];
                arr.copy_from_slice(&bytes[..8]);
                format_float(f64::from_le_bytes(arr))
            } else if let Ok(text) = std::str::from_utf8(bytes) {
                text.to_string()
            } else {
                return None;
            }
        }

        // Stored in PostgreSQL's own wire layout, so the text form is derived
        // from the same bytes the binary path sends unchanged. Deriving both
        // from one source is the point: a `NUMERIC` once reached a client
        // multiplied by a power of ten because the two paths each worked the
        // value out separately.
        DbType::INTERVAL => match crate::core::pg_types::format_interval(bytes) {
            Some(s) => s,
            None => return None,
        },
        DbType::MACADDR | DbType::MACADDR8 => crate::core::pg_types::format_macaddr(bytes),
        DbType::BIT | DbType::VARBIT => match crate::core::pg_types::format_bit_string(bytes) {
            Some(s) => s,
            None => return None,
        },
        DbType::DATE => match crate::core::pg_types::format_date(bytes) {
            Some(s) => s,
            None => return None,
        },
        DbType::TIME => match crate::core::pg_types::format_time(bytes) {
            Some(s) => s,
            None => return None,
        },
        DbType::TIMETZ => match crate::core::pg_types::format_timetz(bytes) {
            Some(s) => s,
            None => return None,
        },
        DbType::POINT => match crate::core::pg_types::format_point(bytes) {
            Some(s) => s,
            None => return None,
        },
        DbType::LINE => match crate::core::pg_types::format_line(bytes) {
            Some(s) => s,
            None => return None,
        },
        DbType::LSEG => match crate::core::pg_types::format_lseg(bytes) {
            Some(s) => s,
            None => return None,
        },
        DbType::BOX => match crate::core::pg_types::format_box(bytes) {
            Some(s) => s,
            None => return None,
        },
        DbType::PATH => match crate::core::pg_types::format_path(bytes) {
            Some(s) => s,
            None => return None,
        },
        DbType::VECTOR | DbType::HALFVEC | DbType::SPARSEVEC => match crate::core::vector::format_stored(bytes) {
            Some(s) => s,
            None => return None,
        },
        DbType::POLYGON => match crate::core::pg_types::format_polygon(bytes) {
            Some(s) => s,
            None => return None,
        },
        DbType::CIRCLE => match crate::core::pg_types::format_circle(bytes) {
            Some(s) => s,
            None => return None,
        },
        DbType::INT4RANGE
        | DbType::INT8RANGE
        | DbType::NUMRANGE
        | DbType::TSRANGE
        | DbType::TSTZRANGE
        | DbType::DATERANGE => match crate::core::pg_types::format_range(&db_type, bytes) {
            Some(s) => s,
            None => return None,
        },

        DbType::START | DbType::END | DbType::NULL => {
            // Already handled at top, but keep arm to satisfy match exhaustiveness.
            return None;
        }
    };

    trace!("Formatted column text: {}", s);

    Some(s)
}

/// Runs the authentication exchange for one connection.
///
/// Returns the authenticated principal, or an error whose message is what the
/// client is told. Every failure reports the same thing — a wrong password and
/// an unknown user are indistinguishable, so the protocol cannot be used to
/// enumerate accounts.
async fn authenticate<S>(
    database: &Arc<Database>,
    stream: &mut S,
    parameters: &HashMap<String, String>,
    config: &AuthConfig,
    peer_uid: Option<u32>,
) -> io::Result<Principal>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    use crate::auth::{AuthMethod, ScramServer, Verifier};

    let user = parameters.get("user").cloned().unwrap_or_default();

    if config.method == AuthMethod::Trust {
        // As the named role, with its attributes; never an administrator by
        // itself (`auth::trust_login`). Refused as PostgreSQL refuses a
        // `trust` login of a role that does not exist (28000).
        let superuser = crate::auth::trust_login(database, &user, Some(&config.bootstrap_user))
            .await
            .map_err(|message| io::Error::new(io::ErrorKind::NotFound, message))?;
        send_auth_ok(stream).await?;
        return Ok(Principal {
            name: user,
            superuser,
            authenticated: false,
        });
    }

    if user.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "no user name was supplied",
        ));
    }

    // A missing role still runs the exchange to completion, so the timing and
    // the messages match those of a wrong password.
    let role = crate::auth::lookup_role(database, &user).await;
    let verifier = role
        .as_ref()
        .and_then(|r| r.verifier.clone())
        .unwrap_or(Verifier::Plain(String::new()));
    let may_login = role.as_ref().map(|r| r.can_login).unwrap_or(false);
    let superuser = role.as_ref().map(|r| r.is_superuser).unwrap_or(false);
    let md5_verifier = matches!(verifier, Verifier::Md5 { .. });

    let denied = || {
        io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("password authentication failed for user \"{}\"", user),
        )
    };

    match config.method {
        AuthMethod::Trust => unreachable!("handled above"),

        // The role a verified TLS client certificate names, with no password
        // asked for (`AuthMethod::Cert`). Without TLS, or without a
        // certificate the CA signed, there is no one to name.
        AuthMethod::Cert => {
            let named = client_cert::current().is_some_and(|der| client_cert::names(&der, &user));
            if !named || !may_login {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!("certificate authentication failed for user \"{}\"", user),
                ));
            }
        }

        // The role named after the operating-system user the kernel says
        // connected, with no password asked for. Only a caller on the unix
        // socket has such a user; over TCP it would be the caller's word, so
        // a TCP caller is refused even if the method somehow reaches it.
        AuthMethod::Peer => {
            #[cfg(unix)]
            let connected_as = peer_uid.and_then(crate::native_auth::os_user_name);
            #[cfg(not(unix))]
            let connected_as: Option<String> = {
                let _ = peer_uid;
                None
            };
            if connected_as.as_deref() != Some(user.as_str()) || !may_login {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!("Peer authentication failed for user \"{}\"", user),
                ));
            }
        }

        AuthMethod::Password => {
            // AuthenticationCleartextPassword
            send_message(stream, b'R', &3i32.to_be_bytes()).await?;
            let password = read_password_message(stream).await?;
            if !may_login || !crate::auth::verify_password(&verifier, &user, &password) {
                return Err(denied());
            }
        }

        AuthMethod::Md5 => {
            let mut salt = [0u8; 4];
            crate::auth::fill_random(&mut salt);
            let mut payload = Vec::with_capacity(8);
            payload.extend_from_slice(&5i32.to_be_bytes());
            payload.extend_from_slice(&salt);
            send_message(stream, b'R', &payload).await?;

            let response = read_password_message(stream).await?;
            if !may_login || !crate::auth::verify_md5(&verifier, &user, &salt, &response) {
                return Err(denied());
            }
        }

        AuthMethod::ScramSha256 => {
            // AuthenticationSASL, offering the one mechanism implemented.
            let mut payload = Vec::new();
            payload.extend_from_slice(&10i32.to_be_bytes());
            payload.extend_from_slice(b"SCRAM-SHA-256\0");
            payload.push(0);
            send_message(stream, b'R', &payload).await?;

            let (mechanism, client_first) = read_sasl_initial_response(stream).await?;
            if mechanism != "SCRAM-SHA-256" {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unsupported SASL mechanism: {}", mechanism),
                ));
            }

            let (server, server_first) = ScramServer::start(verifier, &client_first)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;

            // AuthenticationSASLContinue
            let mut payload = Vec::new();
            payload.extend_from_slice(&11i32.to_be_bytes());
            payload.extend_from_slice(server_first.as_bytes());
            send_message(stream, b'R', &payload).await?;

            let client_final = read_password_message(stream).await?;
            let server_final = server.finish(&client_final).map_err(|_| denied())?;
            if !may_login {
                return Err(denied());
            }

            // AuthenticationSASLFinal
            let mut payload = Vec::new();
            payload.extend_from_slice(&12i32.to_be_bytes());
            payload.extend_from_slice(server_final.as_bytes());
            send_message(stream, b'R', &payload).await?;
        }
    }

    send_auth_ok(stream).await?;
    // RD3: md5 is accepted where configured, and every such login is
    // warned about, in the log and to the client.
    if md5_verifier && crate::auth::warn_if_md5_login(role.as_ref().and_then(|r| r.verifier.as_ref()), &user, &database.name, "pgwire") {
        send_notice(stream, "01000", &crate::auth::md5_login_warning(&user)).await?;
    }
    Ok(Principal {
        name: user,
        superuser,
        authenticated: true,
    })
}

/// Reads a PasswordMessage ('p') and returns its payload as text.
async fn read_password_message<S>(stream: &mut S) -> io::Result<String>
where
    S: AsyncRead + Unpin,
{
    let (tag, payload) = read_message(stream).await?;
    if tag != b'p' {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "expected a password message",
        ));
    }
    // The trailing NUL is present for a password but not for SASL data.
    let end = payload
        .iter()
        .position(|&b| b == 0)
        .unwrap_or(payload.len());
    Ok(String::from_utf8_lossy(&payload[..end]).to_string())
}

/// Reads a SASLInitialResponse: mechanism name, length, then the client's
/// first message.
async fn read_sasl_initial_response<S>(stream: &mut S) -> io::Result<(String, String)>
where
    S: AsyncRead + Unpin,
{
    let (tag, payload) = read_message(stream).await?;
    if tag != b'p' {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "expected a SASL initial response",
        ));
    }

    let (mechanism, i) = read_cstring_owned(&payload, 0)?;
    let (len, i) = read_i32_be_from(&payload, i)?;
    if len < 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "SASL initial response has no data",
        ));
    }
    let end = (i + len as usize).min(payload.len());
    Ok((
        mechanism,
        String::from_utf8_lossy(&payload[i..end]).to_string(),
    ))
}

/// Reads one tagged protocol message.
async fn read_message<S>(stream: &mut S) -> io::Result<(u8, Vec<u8>)>
where
    S: AsyncRead + Unpin,
{
    let mut tag = [0u8; 1];
    stream.read_exact(&mut tag).await?;
    let len = read_i32_be(stream).await?;
    // Only authentication exchanges read through here, before the client has
    // proved anything, so the length is capped as PostgreSQL caps an auth
    // message (PG_MAX_AUTH_TOKEN_LENGTH) rather than allocated as asked.
    if len > MAX_AUTH_MESSAGE_LENGTH {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "authentication message too long",
        ));
    }
    if len < 4 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid message length",
        ));
    }
    let mut payload = vec![0u8; (len - 4) as usize];
    stream.read_exact(&mut payload).await?;
    Ok((tag[0], payload))
}

async fn send_auth_ok<S>(stream: &mut S) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    let mut payload = Vec::with_capacity(4);
    payload.extend_from_slice(&0i32.to_be_bytes());
    send_message(stream, b'R', &payload).await
}

async fn send_parameter_status<S>(stream: &mut S, key: &str, value: &str) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    let mut payload = Vec::with_capacity(key.len() + value.len() + 2);
    payload.extend_from_slice(key.as_bytes());
    payload.push(0);
    payload.extend_from_slice(value.as_bytes());
    payload.push(0);
    send_message(stream, b'S', &payload).await
}

async fn send_backend_key_data<S>(stream: &mut S, pid: i32, key: i32) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    // What a client sends back in a CancelRequest to stop this session's
    // running statement; see `cancel::register_session`.
    let mut payload = Vec::with_capacity(8);
    payload.extend_from_slice(&pid.to_be_bytes());
    payload.extend_from_slice(&key.to_be_bytes());
    send_message(stream, b'K', &payload).await
}

async fn send_ready_for_query<S>(stream: &mut S, status: u8) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    let _ = SESSION_CANCEL.try_with(|session| session.became_idle(status));
    send_message(stream, b'Z', &[status]).await?;
    // The end of a statement or batch: the client is waiting for all of it.
    stream.flush().await
}

async fn send_command_complete<S>(stream: &mut S, tag: &str) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    // Whatever the engine raised for this statement goes first, as
    // PostgreSQL orders it: notices, then the completion they belong to.
    for notice in crate::core::notice::drain() {
        send_engine_notice(stream, &notice).await?;
    }
    let mut payload = Vec::with_capacity(tag.len() + 1);
    payload.extend_from_slice(tag.as_bytes());
    payload.push(0);
    send_message(stream, b'C', &payload).await
}

/// A `NoticeResponse` for a notice the engine raised: severity (localised
/// `S` and non-localised `V`), SQLSTATE and message.
async fn send_engine_notice<S>(stream: &mut S, notice: &crate::core::notice::Notice) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    let mut payload = Vec::with_capacity(notice.message.len() + 32);
    for (field, value) in [
        (b'S', notice.severity),
        (b'V', notice.severity),
        (b'C', notice.sqlstate),
        (b'M', notice.message.as_str()),
    ] {
        payload.push(field);
        payload.extend_from_slice(value.as_bytes());
        payload.push(0);
    }
    payload.push(0);
    send_message(stream, b'N', &payload).await
}

/// The name in an error's `constraint "name"`, its first.
fn quoted_constraint(message: &str) -> Option<&str> {
    let at = message.find("constraint \"")? + "constraint \"".len();
    let end = message[at..].find('"')?;
    Some(&message[at..at + end]).filter(|n| !n.is_empty())
}

/// A foreign key violation's message split as PostgreSQL sends it.
struct ForeignKeyFields<'m> {
    /// The message without the key.
    message: &'m str,
    /// `Key (cols)=(vals) is …`, ended by a full stop.
    detail: Option<String>,
    /// The referencing table (PostgreSQL's TABLE NAME for both wordings).
    table: String,
}

/// The engine's two wordings: `insert or update on table "c" violates foreign
/// key constraint "f": key (a)=(1) is not present in table "p"`, and `update
/// or delete on table "p" violates foreign key constraint "f" on table "c"`
/// with an optional `: key (a)=(1) is still referenced from table "c"`.
/// `None` for any other text.
fn foreign_key_fields(message: &str) -> Option<ForeignKeyFields<'_>> {
    let quoted_after = |text: &str, lead: &str| -> Option<String> {
        let rest = text.strip_prefix(lead)?;
        let end = rest.find('"')?;
        Some(rest[..end].to_string())
    };
    let (head, detail) = match message.find(": key (") {
        Some(at) => {
            let key = &message[at + ": key ".len()..];
            (&message[..at], Some(format!("Key {key}.")))
        }
        None => (message, None),
    };
    let table = if head.starts_with("insert or update on table \"") {
        quoted_after(head, "insert or update on table \"")?
    } else if head.starts_with("update or delete on table \"") && head.contains("\" violates foreign key constraint \"") {
        let at = head.rfind(" on table \"")?;
        quoted_after(&head[at..], " on table \"")?
    } else {
        return None;
    };
    if !head.contains(" violates foreign key constraint \"") {
        return None;
    }
    Some(ForeignKeyFields { message: head, detail, table })
}

async fn send_error_response<S>(stream: &mut S, sqlstate: &str, message: &str) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    send_error_response_at(stream, sqlstate, message, None).await
}

/// [`send_error_response`] with the statement position the error points at
/// (the `P` field: 1-based, in characters), as PostgreSQL sends it.
async fn send_error_response_at<S>(stream: &mut S, sqlstate: &str, message: &str, position: Option<usize>) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    // Whatever the statement raised before it failed goes first, as
    // PostgreSQL sends it (`RAISE NOTICE` then `RAISE EXCEPTION`): it was
    // dropped with the statement's notices when no completion followed.
    for notice in crate::core::notice::drain() {
        send_engine_notice(stream, &notice).await?;
    }
    // A name stored with its spaces stood in for, as the client wrote it.
    let message = crate::core::sql_scan::shown_spaces(message);
    let message: &str = &message;
    // ErrorResponse fields: (type_byte, cstring)..., terminated by 0.
    // Minimal set: Severity (S), SQLSTATE (C), Message (M)
    let mut payload = Vec::new();

    payload.push(b'S');
    payload.extend_from_slice(b"ERROR");
    payload.push(0);

    payload.push(b'C');
    payload.extend_from_slice(sqlstate.as_bytes());
    payload.push(0);

    // A foreign key's violation as PostgreSQL lays it out: the key in DETAIL
    // (`Key (a)=(20) is not present in table "p".`), and the referencing
    // table and its schema as fields of their own, which ORMs read.
    let fk = (sqlstate == "23503").then(|| foreign_key_fields(message)).flatten();
    payload.push(b'M');
    payload.extend_from_slice(fk.as_ref().map_or(message, |f| f.message).as_bytes());
    payload.push(0);
    if let Some(f) = &fk {
        if let Some(detail) = &f.detail {
            payload.push(b'D');
            payload.extend_from_slice(detail.as_bytes());
            payload.push(0);
        }
        payload.push(b's');
        payload.extend_from_slice(b"public");
        payload.push(0);
        payload.push(b't');
        payload.extend_from_slice(f.table.as_bytes());
        payload.push(0);
    }

    if let Some(position) = position {
        payload.push(b'P');
        payload.extend_from_slice(position.to_string().as_bytes());
        payload.push(0);
    }

    // The constraint an integrity error names, as its own field: what an ORM
    // maps the error to a key or a check by (node-postgres's `constraint`,
    // Npgsql's `ConstraintName`).
    if sqlstate.starts_with("23")
        && let Some(name) = quoted_constraint(message)
    {
        payload.push(b'n');
        payload.extend_from_slice(name.as_bytes());
        payload.push(0);
    }

    // PostgreSQL's routine for the one error a driver dispatches on by it
    // (see `CACHED_PLAN_ROUTINE`).
    if sqlstate == "0A000" && message == CACHED_PLAN_CHANGED {
        payload.push(b'R');
        payload.extend_from_slice(CACHED_PLAN_ROUTINE.as_bytes());
        payload.push(0);
    }

    payload.push(0);

    send_message(stream, b'E', &payload).await?;
    // Sent now rather than at the next `ReadyForQuery`: an error must reach
    // the client even on a path that ends the session instead.
    stream.flush().await
}
/// A `NoticeResponse`: something the client should hear about that is not an
/// error. `BEGIN` inside a block and `COMMIT` outside one are both notices in
/// PostgreSQL, not failures, and a driver that saw them as errors would abort
/// work that is meant to carry on.
async fn send_notice<S>(stream: &mut S, sqlstate: &str, message: &str) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    let mut payload = Vec::new();

    payload.push(b'S');
    payload.extend_from_slice(b"WARNING");
    payload.push(0);

    payload.push(b'C');
    payload.extend_from_slice(sqlstate.as_bytes());
    payload.push(0);

    payload.push(b'M');
    payload.extend_from_slice(message.as_bytes());
    payload.push(0);

    payload.push(0);

    send_message(stream, b'N', &payload).await
}

async fn send_row_description<S, N>(
    stream: &mut S,
    fields: &[(N, DbType)],
    result_formats: &[i16],
) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
    N: AsRef<str>,
{
    // RowDescription message:
    // 'T'
    // int32 length
    // int16 field_count
    // For each field:
    //   string field_name
    //   int32 table_oid (0 = no table)
    //   int16 column_attr (0 = no column)
    //   int32 type_oid
    //   int16 type_size
    //   int32 type_modifier
    //   int16 format_code (0 = text, 1 = binary)

    let mut payload = Vec::new();

    // number of fields
    payload.extend_from_slice(&(fields.len() as i16).to_be_bytes());

    // Each column's table, number and declared type, when the statement's
    // items are columns of its tables (`DESCRIBED`). Taken only where they
    // line up with the fields described.
    let origins = DESCRIBED
        .try_with(|(database, sql)| {
            let flat = crate::core::sql_scan::flatten_whitespace(sql);
            if flat.trim_start().get(..6).is_some_and(|w| w.eq_ignore_ascii_case("SELECT")) {
                return crate::core::rql::catalog_model::column_origins(database, &flat);
            }
            // A write's `RETURNING`: each echoed column's type and modifier.
            let purpose = recognize_query_purpose(&flat)?;
            let table = match &purpose {
                QueryPurpose::UpdateRow(sql) => sql.split_whitespace().nth(1)?.trim_matches('"').to_string(),
                QueryPurpose::DeleteRow(sql) => sql.split_whitespace().nth(2)?.trim_matches('"').to_string(),
                QueryPurpose::InsertRow(ir) => ir.table_name.clone(),
                _ => return None,
            };
            crate::core::rql::catalog_model::returning_origins(database, &table, &flat)
        })
        .ok()
        .flatten()
        .filter(|o| o.len() == fields.len());

    for (i, (name, db_type)) in fields.iter().enumerate() {
        // field name, a quoted name's spaces as the client wrote them
        payload.extend_from_slice(crate::core::sql_scan::shown_spaces(name.as_ref()).as_bytes());
        payload.push(0);

        let oid = db_type.pg_oid();
        let origin = origins.as_ref().and_then(|o| o[i]);
        // The declared type where it is the one described or its narrowing:
        // a `varchar(n)` described as `text` is `varchar` with its length.
        let (type_oid, typmod) = match origin {
            Some(o) if o.type_oid as u32 == oid => (oid as i32, o.typmod),
            Some(o) if oid == 25 && matches!(o.type_oid, 1043) => (o.type_oid, o.typmod),
            _ => (oid as i32, db_type.pg_typmod()),
        };
        // An unsigned byte keeps its mark whatever the catalogue's column
        // says (`db_type::U8_TYPMOD`): a SQL Server client reads a tinyint.
        let typmod = if *db_type == DbType::U8 { crate::core::db_type::U8_TYPMOD } else { typmod };

        // table_oid
        payload.extend_from_slice(&origin.map_or(0, |o| o.table_oid).to_be_bytes());

        // column_attr
        payload.extend_from_slice(&origin.map_or(0, |o| o.attnum).to_be_bytes());

        // type_oid
        payload.extend_from_slice(&type_oid.to_be_bytes());

        // type_size
        let size = db_type.pg_type_size();
        payload.extend_from_slice(&(size as i16).to_be_bytes());

        // type_modifier: a declared length, precision and scale or
        // fractional digits as PostgreSQL reports them; -1 for none.
        payload.extend_from_slice(&typmod.to_be_bytes());

        // format_code
        let format_code = if result_formats.is_empty() {
            0
        } else if result_formats.len() == 1 {
            result_formats[0]
        } else {
            *result_formats.get(i).unwrap_or(&0)
        };
        payload.extend_from_slice(&format_code.to_be_bytes());
    }

    send_message(stream, b'T', &payload).await
}

async fn send_parameter_description<S>(stream: &mut S, param_oids: &[i32]) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    let mut payload = Vec::with_capacity(2 + (4 * param_oids.len()));
    let count: i16 = param_oids.len().try_into().unwrap_or(i16::MAX);
    payload.extend_from_slice(&count.to_be_bytes());
    for oid in param_oids {
        payload.extend_from_slice(&oid.to_be_bytes());
    }
    // ParameterDescription
    send_message(stream, b't', &payload).await
}

async fn send_data_row<S>(stream: &mut S, values: &[Option<&[u8]>]) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    // One place counts every row any statement returns — a `SELECT`, a
    // `RETURNING`, `SHOW TABLES`, a catalogue view — because they all leave
    // through here. Counting at each producer instead would have missed
    // whichever one was added next.
    #[cfg(feature = "query_stats")]
    crate::core::query_stats::note_rows(1);

    // The whole frame in one buffer, length patched in at the end, so the
    // row is one write.
    let mut frame = Vec::with_capacity(
        7 + values.iter().map(|v| 4 + v.map_or(0, <[u8]>::len)).sum::<usize>(),
    );
    let start = wire_out::begin_message(&mut frame, b'D');
    let count: i16 = values.len().try_into().unwrap_or(i16::MAX);
    frame.extend_from_slice(&count.to_be_bytes());

    for v in values {
        match v {
            None => frame.extend_from_slice(&(-1i32).to_be_bytes()),
            Some(bytes) => {
                let len: i32 = bytes.len().try_into().unwrap_or(i32::MAX);
                frame.extend_from_slice(&len.to_be_bytes());
                frame.extend_from_slice(bytes);
            }
        }
    }

    wire_out::finish_message(&mut frame, start)?;
    stream.write_all(&frame).await
}

// fn db_type_to_pg(t: DbType) -> (i32, i16) {
//     // OIDs: https://www.postgresql.org/docs/current/datatype-oid.html
//     match t {
//         DbType::I8 | DbType::U8 => (21, 2), // int2
//         DbType::I16 | DbType::U16 => (21, 2),
//         DbType::I32 | DbType::U32 => (23, 4), // int4
//         DbType::I64 | DbType::U64 => (20, 8), // int8
//         DbType::I128 | DbType::U128 => (1700, -1), // numeric
//         DbType::F32 => (700, 4),
//         DbType::F64 => (701, 8),
//         DbType::DATETIME => (1114, 8),
//         DbType::BOOL => (16, 1),
//         DbType::CHAR | DbType::STRING | DbType::UNKNOWN | DbType::NULL | DbType::START | DbType::END => (25, -1),
//     }
// }

async fn send_message<S>(stream: &mut S, tag: u8, payload: &[u8]) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    let len: i32 = (4 + payload.len())
        .try_into()
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "message too large"))?;

    let mut header = [0u8; 5];
    header[0] = tag;
    header[1..].copy_from_slice(&len.to_be_bytes());
    // The end of an autocommit statement's reply waits for its locks'
    // release (see `ReplyHold`).
    if hold_reply(tag, &header, payload) {
        return Ok(());
    }
    stream.write_all(&header).await?;
    stream.write_all(payload).await?;
    // Not flushed here. The session stream (`wire_out::WireStream`) buffers,
    // and is flushed at `ReadyForQuery`, at a `Flush` message, on an error,
    // and before any read that has to wait on the client — the last of which
    // covers every exchange, such as authentication, that waits for a reply
    // without a `ReadyForQuery`. The few writes made before the session is
    // wrapped flush themselves.
    Ok(())
}

/// PostgreSQL's `PQ_LARGE_MESSAGE_LIMIT` and `PQ_SMALL_MESSAGE_LIMIT`.
const LARGE_MESSAGE_LIMIT: u64 = 0x3fff_ffff;
const SMALL_MESSAGE_LIMIT: u64 = 10_000;

/// The longest body a frontend message of type `tag` may have, as
/// PostgreSQL's `SocketBackend` assigns it: messages that carry statement text
/// or data may be large, the fixed-shape control messages may not. A type
/// PostgreSQL does not accept gets the small limit; it is refused once read.
fn frontend_message_limit(tag: u8) -> u64 {
    match tag {
        // Query, FunctionCall, CopyData, Bind, Parse.
        b'Q' | b'F' | b'd' | b'B' | b'P' => LARGE_MESSAGE_LIMIT,
        // Terminate, Close, Describe, Execute, Flush, Sync, CopyDone, CopyFail.
        _ => SMALL_MESSAGE_LIMIT,
    }
}

/// Reads a message body of `len` bytes, growing the buffer as bytes arrive.
///
/// The length has passed the type's limit, but it is still only a claim: a
/// client that claims 900 MB and sends nothing would otherwise pin 900 MB for
/// as long as it keeps the socket open. The buffer starts small and grows by
/// what has actually been read.
/// The rest of a frame whose tag has been read: its length, checked against
/// the type's limit before anything is allocated (as PostgreSQL does: a
/// length is only a claim, and allocating whatever an authenticated client
/// claims let one message pin up to 2 GB), then its body.
async fn read_frame_body<S>(stream: &mut S, tag: u8) -> io::Result<Vec<u8>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let len = read_i32_be(stream).await?;
    let body = i64::from(len) - 4;
    if body < 0 || body as u64 > frontend_message_limit(tag) {
        let _ = send_fatal_error_response(stream, "08P01", "invalid message length").await;
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid message length",
        ));
    }
    read_message_body(stream, body as usize).await
}

/// The statement text the portal an `Execute` payload names will run, if
/// the portal is known.
fn portal_sql(state: &SessionState, execute: &[u8]) -> Option<StdArc<str>> {
    // The portal's name, borrowed from the payload.
    let end = execute.iter().position(|b| *b == 0)?;
    let portal = std::str::from_utf8(&execute[..end]).ok()?;
    let info = state.portals.get(portal)?;
    state.statements.get(&info.stmt_name).map(|s| s.sql.clone())
}

/// The frames that say where an extended-query batch stands after an
/// `Execute`: another `Execute` (the batch goes on), or `Sync`, `Flush`, a
/// simple `Query` or `Terminate` (it does not).
fn is_batch_boundary(tag: u8) -> bool {
    matches!(tag, b'E' | b'S' | b'H' | b'Q' | b'X')
}

/// How much [`read_ahead`] buffers before giving up and answering "no
/// batch": a client that streams frames with no `Execute`, `Sync` or `Flush`
/// in them must not make the session hold them all.
const READ_AHEAD_LIMIT: usize = 16 << 20;

/// Reads frames past an `Execute` into `pending` until one says whether
/// another statement follows before the `Sync` (see `is_batch_boundary`),
/// and returns that frame's tag. `None` at end of input or past
/// [`READ_AHEAD_LIMIT`]: the caller treats both as a batch, since no Sync
/// has said the statement stands alone.
///
/// Safe to wait on: a client may not count on any reply before it sends
/// `Sync` or `Flush` (PostgreSQL buffers until then), so after an `Execute`
/// one of those, or another `Execute`, always comes.
async fn read_ahead<S>(
    stream: &mut S,
    pending: &mut std::collections::VecDeque<(u8, Vec<u8>)>,
) -> io::Result<Option<u8>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    if let Some(tag) = pending.iter().map(|(tag, _)| *tag).find(|tag| is_batch_boundary(*tag)) {
        return Ok(Some(tag));
    }
    let mut held: usize = pending.iter().map(|(_, payload)| payload.len() + 5).sum();
    loop {
        if held > READ_AHEAD_LIMIT {
            return Ok(None);
        }
        let mut tag = [0u8; 1];
        match stream.read_exact(&mut tag).await {
            Ok(_) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
            Err(e) => return Err(e),
        }
        let payload = read_frame_body(stream, tag[0]).await?;
        held += payload.len() + 5;
        pending.push_back((tag[0], payload));
        if is_batch_boundary(tag[0]) {
            return Ok(Some(tag[0]));
        }
    }
}

async fn read_message_body<S>(stream: &mut S, len: usize) -> io::Result<Vec<u8>>
where
    S: AsyncRead + Unpin,
{
    const STEP: usize = 1 << 20;
    let mut payload: Vec<u8> = Vec::with_capacity(len.min(STEP));
    while payload.len() < len {
        let want = (len - payload.len()).min(STEP);
        let start = payload.len();
        payload.resize(start + want, 0);
        stream.read_exact(&mut payload[start..]).await?;
    }
    Ok(payload)
}

async fn read_i32_be<S>(stream: &mut S) -> io::Result<i32>
where
    S: AsyncRead + Unpin,
{
    let mut buf = [0u8; 4];
    stream.read_exact(&mut buf).await?;
    Ok(i32::from_be_bytes(buf))
}

/// The `key=value` pairs of a StartupMessage, after its four-byte version.
///
/// The user name is here, so authentication cannot begin until it is read —
/// which is why the parameters can no longer be discarded.
fn parse_startup_parameters(payload: &[u8]) -> HashMap<String, String> {
    let mut out = HashMap::new();
    // The first four bytes are the protocol version.
    let mut i = 4usize;
    while i < payload.len() {
        let (key, next) = match read_cstring_owned(payload, i) {
            Ok(v) => v,
            Err(_) => break,
        };
        if key.is_empty() {
            break;
        }
        let (value, next) = match read_cstring_owned(payload, next) {
            Ok(v) => v,
            Err(_) => break,
        };
        out.insert(key, value);
        i = next;
    }
    out
}

/// PostgreSQL's `MAX_STARTUP_PACKET_LENGTH`.
const MAX_STARTUP_PACKET_LENGTH: i32 = 10_000;
/// PostgreSQL's `PG_MAX_AUTH_TOKEN_LENGTH`, plus the four length bytes.
const MAX_AUTH_MESSAGE_LENGTH: i32 = 65_535 + 4;

async fn read_startup_packet<S>(stream: &mut S) -> io::Result<(i32, Vec<u8>)>
where
    S: AsyncRead + Unpin,
{
    let len = read_i32_be(stream).await?;
    // Bounded before allocating: the length is chosen by a client that has not
    // authenticated, and up to 2 GiB of `vec![0; len]` was an allocation the
    // process could not survive. PostgreSQL caps the startup packet at 10,000
    // bytes (MAX_STARTUP_PACKET_LENGTH) for the same reason.
    if !(8..=MAX_STARTUP_PACKET_LENGTH).contains(&len) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid startup packet",
        ));
    }
    let mut buf = vec![0u8; (len - 4) as usize];
    stream.read_exact(&mut buf).await?;
    Ok((len, buf))
}

/// [`read_startup_packet`], telling the client why before the connection is
/// closed over a length out of range.
///
/// The refusal used to be silent — the socket simply closed — so a client
/// with a broken framing layer saw a reset and nothing to say what it had
/// sent wrong. `08P01` with PostgreSQL's wording for it. Best-effort, and
/// bounded by the handshake deadline underneath: the client that sent a
/// nonsense length may not be reading at all.
async fn read_startup_packet_or_refuse<S>(stream: &mut S) -> io::Result<(i32, Vec<u8>)>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    match read_startup_packet(stream).await {
        Err(e) if e.kind() == io::ErrorKind::InvalidData => {
            let _ =
                send_fatal_error_response(stream, "08P01", "invalid length of startup packet")
                    .await;
            Err(e)
        }
        other => other,
    }
}

async fn send_fatal_error_response<S>(
    stream: &mut S,
    sqlstate: &str,
    message: &str,
) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    let mut payload = Vec::new();

    payload.push(b'S');
    payload.extend_from_slice(b"FATAL");
    payload.push(0);

    payload.push(b'C');
    payload.extend_from_slice(sqlstate.as_bytes());
    payload.push(0);

    payload.push(b'M');
    payload.extend_from_slice(message.as_bytes());
    payload.push(0);

    payload.push(0);

    send_message(stream, b'E', &payload).await?;
    // The session ends after this; nothing else will flush it.
    stream.flush().await
}

/// Installs the process-wide crypto provider rustls needs.
///
/// rustls 0.23 refuses to build a configuration until one is chosen, and
/// panics rather than erroring if it is missing. Installing it once here means
/// a TLS listener works with no set-up from the caller.
fn ensure_crypto_provider() {
    use std::sync::Once;
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        // Already installed by another component is not a failure.
        // In a `fips` build, the FIPS provider: approved suites and key
        // exchanges only, from the validated module.
        // Either way with the process's key exchange groups (hybrid
        // ML-KEM first unless `--tls-key-exchange` says otherwise).
        #[cfg(feature = "fips")]
        let _ = rastcp::tls::with_key_exchange(rustls::crypto::default_fips_provider()).install_default();
        #[cfg(not(feature = "fips"))]
        rastcp::tls::install_default_provider();
    });
}

/// The TLS acceptor for a certificate chain and key in PEM files, or for a
/// self-signed pair made now when neither is given: what the PostgreSQL port
/// serves, and the Redis port under `--kv-tls on`.
pub fn tls_acceptor(cert_path: Option<&str>, key_path: Option<&str>) -> io::Result<TlsAcceptor> {
    build_tls_acceptor(&TlsConfig {
        mode: TlsMode::Require,
        cert_path: cert_path.map(str::to_string),
        key_path: key_path.map(str::to_string),
    })
}

fn build_tls_acceptor(tls: &TlsConfig) -> io::Result<TlsAcceptor> {
    ensure_crypto_provider();
    let (certs, key) = match (&tls.cert_path, &tls.key_path) {
        (Some(cert_path), Some(key_path)) => load_tls_from_pem(cert_path, key_path)?,
        (None, None) => {
            // Reuse rastcp's self-signed generator.
            rastcp::cert::generate_self_signed_cert()
                .map_err(|e| io::Error::new(io::ErrorKind::Other, e.to_string()))?
        }
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "pgwire TLS requires both --pg-cert and --pg-key, or neither",
            ));
        }
    };

    // With `--pg-client-ca`, a client may present a certificate, which is
    // verified against it; one that presents none still connects, and
    // authenticates as its method says. `cert` authentication then needs one.
    let builder = rustls::ServerConfig::builder();
    let builder = match client_cert::ca() {
        None => builder.with_no_client_auth(),
        Some(ca_path) => {
            let mut roots = rustls::RootCertStore::empty();
            let pem = std::fs::read(ca_path)?;
            for cert in rustls_pemfile::certs(&mut BufReader::new(pem.as_slice())) {
                roots
                    .add(cert?)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, format!("--pg-client-ca: {e}")))?;
            }
            let verifier = rustls::server::WebPkiClientVerifier::builder(StdArc::new(roots))
                .allow_unauthenticated()
                .build()
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, format!("--pg-client-ca: {e}")))?;
            builder.with_client_cert_verifier(verifier)
        }
    };
    let config = builder
        .with_single_cert(certs, key)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;

    Ok(TlsAcceptor::from(StdArc::new(config)))
}

fn load_tls_from_pem(
    cert_path: &str,
    key_path: &str,
) -> io::Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)> {
    let cert_bytes = std::fs::read(cert_path)?;
    let key_bytes = std::fs::read(key_path)?;

    let mut cert_reader = BufReader::new(cert_bytes.as_slice());
    let certs = rustls_pemfile::certs(&mut cert_reader)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;

    let mut key_reader = BufReader::new(key_bytes.as_slice());
    let key = rustls_pemfile::private_key(&mut key_reader)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "no private key found"))?
        .clone_key();

    Ok((certs, key))
}

fn read_cstring(bytes: &[u8]) -> &str {
    let end = bytes.iter().position(|&b| b == 0).unwrap_or(bytes.len());
    std::str::from_utf8(&bytes[..end]).unwrap_or("")
}

#[cfg(test)]
mod descriptor_budget_tests {
    use super::*;

    /// A soft limit short of the cap is raised as far as the cap needs, and
    /// the cap then stands.
    #[test]
    fn a_short_soft_limit_is_raised_to_what_the_cap_needs() {
        assert_eq!(
            plan_descriptors(500, 1024, 524_288),
            DescriptorPlan {
                raise_soft_to: Some(500 * FDS_PER_CONNECTION + RESERVED_SERVER_FDS),
                max_connections: 500,
            }
        );
    }

    /// A hard limit the cap cannot fit in lowers the cap, rather than leaving
    /// a cap that runs the process out of descriptors before it refuses
    /// anyone.
    #[test]
    fn a_hard_limit_too_low_for_the_cap_lowers_it() {
        assert_eq!(
            plan_descriptors(500, 1024, 1024),
            DescriptorPlan {
                raise_soft_to: None,
                max_connections: (1024 - RESERVED_SERVER_FDS as usize) / 4,
            }
        );
        assert_eq!(
            plan_descriptors(500, 1024, 2048),
            DescriptorPlan {
                raise_soft_to: Some(2048),
                max_connections: (2048 - RESERVED_SERVER_FDS as usize) / 4,
            }
        );
    }

    /// Enough descriptors already: nothing is raised and nothing lowered,
    /// including under an unlimited soft limit.
    #[test]
    fn a_sufficient_limit_changes_nothing() {
        assert_eq!(
            plan_descriptors(500, 65_536, 65_536),
            DescriptorPlan { raise_soft_to: None, max_connections: 500 }
        );
        assert_eq!(
            plan_descriptors(usize::MAX, u64::MAX, u64::MAX).raise_soft_to,
            None
        );
    }

    /// A limit below the reserve still admits one session rather than none.
    #[test]
    fn the_cap_never_falls_below_one() {
        assert_eq!(connections_within(500, 64), 1);
    }
}

#[cfg(test)]
mod engine_notice_tests {
    use super::*;

    /// A notice the engine raises during a statement reaches the client as a
    /// `NoticeResponse` with S, V, C and M fields, before that statement's
    /// `CommandComplete` — the order PostgreSQL uses and drivers expect.
    #[tokio::test]
    async fn engine_notices_precede_command_complete() {
        let (mut ours, mut theirs) = tokio::io::duplex(4096);
        crate::core::notice::collect(async {
            crate::core::notice::push("WARNING", "01000", "space not returned");
            send_command_complete(&mut ours, "VACUUM").await.unwrap();
            // Sent once: the next statement starts clean.
            send_command_complete(&mut ours, "SELECT 0").await.unwrap();
        })
        .await;
        drop(ours);
        let mut bytes = Vec::new();
        tokio::io::AsyncReadExt::read_to_end(&mut theirs, &mut bytes)
            .await
            .unwrap();

        assert_eq!(bytes[0], b'N', "the notice must come first");
        let len = i32::from_be_bytes(bytes[1..5].try_into().unwrap()) as usize;
        let body = &bytes[5..1 + len];
        let fields: Vec<(u8, String)> = body
            .split(|b| *b == 0)
            .filter(|f| !f.is_empty())
            .map(|f| (f[0], String::from_utf8_lossy(&f[1..]).to_string()))
            .collect();
        assert_eq!(
            fields,
            vec![
                (b'S', "WARNING".to_string()),
                (b'V', "WARNING".to_string()),
                (b'C', "01000".to_string()),
                (b'M', "space not returned".to_string()),
            ]
        );
        let rest = &bytes[1 + len..];
        assert_eq!(rest[0], b'C');
        let tags: Vec<u8> = {
            let mut tags = Vec::new();
            let mut i = 0;
            while i < rest.len() {
                tags.push(rest[i]);
                let l = i32::from_be_bytes(rest[i + 1..i + 5].try_into().unwrap()) as usize;
                i += 1 + l;
            }
            tags
        };
        assert_eq!(tags, vec![b'C', b'C'], "the notice was sent twice");
    }
}

#[cfg(test)]
mod pre_auth_length_tests {
    use super::*;

    /// A client that has not authenticated chooses these lengths. A 2 GiB
    /// claim must be refused as malformed before anything is allocated — the
    /// old code allocated it and only then failed to read (or, on a smaller
    /// machine, took the process down).
    fn run<F: std::future::Future>(f: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(f)
    }

    #[test]
    fn an_oversized_startup_packet_is_refused_before_allocating() {
        run(async {
        for len in [i32::MAX, MAX_STARTUP_PACKET_LENGTH + 1] {
            let bytes = len.to_be_bytes();
            let mut stream: &[u8] = &bytes;
            let err = read_startup_packet(&mut stream).await.unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidData, "length {len}");
        }
        // The largest legal one still reads.
        let mut packet = MAX_STARTUP_PACKET_LENGTH.to_be_bytes().to_vec();
        packet.resize(MAX_STARTUP_PACKET_LENGTH as usize, 0);
        let mut stream: &[u8] = &packet;
        assert!(read_startup_packet(&mut stream).await.is_ok());
        });
    }

    #[test]
    fn an_oversized_auth_message_is_refused_before_allocating() {
        run(async {
        let mut bytes = vec![b'p'];
        bytes.extend_from_slice(&i32::MAX.to_be_bytes());
        let mut stream: &[u8] = &bytes;
        let err = read_message(&mut stream).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        });
    }
}

#[cfg(test)]
mod session_end_tests {
    use super::*;
    use crate::core::database::DEFAULT_DATABASE_NAME;

    /// A session ended by its idle timeout must close even when the client
    /// has stopped reading, rather than wait forever on its goodbye.
    ///
    /// A 16-byte pipe stands in for a client whose receive window has shut:
    /// it reads the startup replies, then nothing more, so the `FATAL` —
    /// longer than the pipe — can never be written in full. Both the error and
    /// the final flush behind it must give up, or the session keeps its
    /// connection slot for as long as the client keeps the socket. Over TCP
    /// the same state needs the kernel's send buffer filled to within a few
    /// bytes of its auto-tuned size, which no test can arrange reliably.
    #[tokio::test]
    async fn an_idle_session_ends_even_when_the_client_is_not_reading() {
        let _ = crate::MAX_PERMITS_THREADS.set(4);
        let _ = crate::BATCH_SIZE.set(10_000);
        let catalog = DatabaseCatalog::open(None, DEFAULT_DATABASE_NAME)
            .await
            .expect("in-memory catalogue");
        let auth = AuthConfig {
            method: crate::auth::AuthMethod::Trust,
            ..AuthConfig::default()
        };
        let context = ConnectionContext {
            too_many: false,
            handshake_finished: StdArc::new(AtomicBool::new(false)),
            limits: ConnectionLimits {
                idle_session_timeout: Duration::from_millis(100),
                ..ConnectionLimits::default()
            },
            peer_uid: None,
            peer_addr: None,
        };
        let parameters = HashMap::from([("user".to_string(), "rasterized".to_string())]);

        let (mut server_end, mut client_end) = tokio::io::duplex(16);
        // Boxed: the session future holds the whole statement path.
        let session = Box::pin(finish_startup(
            catalog,
            &mut server_end,
            &parameters,
            &auth,
            &context,
        ));
        let client = async {
            // The startup replies, through ReadyForQuery; then silence, with
            // the pipe still open.
            loop {
                let mut header = [0u8; 5];
                client_end.read_exact(&mut header).await.expect("startup reply");
                let len = i32::from_be_bytes(header[1..5].try_into().unwrap()) as usize;
                let mut body = vec![0u8; len - 4];
                client_end.read_exact(&mut body).await.expect("startup reply body");
                if header[0] == b'Z' {
                    break;
                }
            }
        };
        let (ended, ()) =
            tokio::join!(tokio::time::timeout(Duration::from_secs(15), session), client);
        let result = ended.expect("the session must end by itself although the client stopped reading");
        // Ended by the bound on its last write, not by anything else.
        assert_eq!(result.expect_err("the FATAL could not be delivered").kind(), io::ErrorKind::TimedOut);
        drop(client_end);
    }
}

#[cfg(test)]
mod time_setting_tests {
    use super::{format_time_setting, parse_time_setting};
    use std::time::Duration;

    #[test]
    fn units_and_bare_numbers_parse_as_postgresql_reads_them() {
        let ms = |v: u64| Ok(Duration::from_millis(v));
        assert_eq!(parse_time_setting("250", 1), ms(250));
        assert_eq!(parse_time_setting("'250'", 1), ms(250));
        assert_eq!(parse_time_setting("5s", 1), ms(5_000));
        assert_eq!(parse_time_setting("'5 s'", 1), ms(5_000));
        assert_eq!(parse_time_setting("1.5s", 1), ms(1_500));
        assert_eq!(parse_time_setting("2min", 1), ms(120_000));
        assert_eq!(parse_time_setting("1h", 1), ms(3_600_000));
        assert_eq!(parse_time_setting("1d", 1), ms(86_400_000));
        assert_eq!(parse_time_setting("1500us", 1), ms(2));
        assert_eq!(parse_time_setting("0", 1), ms(0));
        // A bare number for `authentication_timeout` is seconds.
        assert_eq!(parse_time_setting("60", 1_000), ms(60_000));
    }

    /// Each of these used to be — or could easily become — a zero, which
    /// disables the timeout instead of setting it.
    #[test]
    fn anything_else_is_refused_rather_than_read_as_zero() {
        for bad in ["", "soon", "-1", "5 parsecs", "1us", "nan", "inf", "99999999999", "1e3"] {
            assert!(parse_time_setting(bad, 1).is_err(), "{:?} must be refused", bad);
        }
    }

    #[test]
    fn show_uses_the_largest_exact_unit() {
        let show = |v: u64| format_time_setting(Duration::from_millis(v));
        assert_eq!(show(0), "0");
        assert_eq!(show(200), "200ms");
        assert_eq!(show(1_500), "1500ms");
        assert_eq!(show(5_000), "5s");
        assert_eq!(show(60_000), "1min");
        assert_eq!(show(90_000), "90s");
        assert_eq!(show(7_200_000), "2h");
        assert_eq!(show(86_400_000), "1d");
    }

    /// What `SHOW` prints, `SET` reads back to the same value.
    #[test]
    fn show_output_round_trips() {
        for v in [1u64, 200, 1_500, 5_000, 60_000, 90_000, 7_200_000, 86_400_000] {
            let d = Duration::from_millis(v);
            assert_eq!(parse_time_setting(&format_time_setting(d), 1), Ok(d));
        }
    }
}

#[cfg(test)]
mod sqlstate_tests {
    use super::{sqlstate_for, sqlstate_in};

    /// A code leading the message is the code, letters and all, also
    /// through `sqlstate_in`, which lowercases the message first: a code
    /// with a letter used to reach the client as XX000.
    #[test]
    fn a_leading_code_with_letters_survives_the_statement_path() {
        for (message, code) in [
            ("0A000: column \"patients.ssn\" is encrypted", "0A000"),
            ("XX001: the chain does not verify", "XX001"),
            ("RDB02: this shard does not own the key", "RDB02"),
            ("42P01: relation \"t\" does not exist", "42P01"),
            ("42710: key 'k' exists", "42710"),
            ("42704: no key 'k'", "42704"),
        ] {
            assert_eq!(sqlstate_for(message), code, "{message:?}");
            assert_eq!(sqlstate_in(message, "VAULT v CREATE KEY 'k'"), code, "{message:?}");
        }
    }

    /// A double quote inside a value, escaped by doubling as the value
    /// messages now write it: the whole value stays one quoted span.
    #[test]
    fn a_doubled_double_quote_stays_inside_its_span() {
        for (message, code) in [
            (r#"invalid input syntax for type bigint: "a"" could not serialize access ""b" for column "m""#, "22P02"),
            (r#"invalid input syntax for type bigint: "a"" deadlock detected ""b" for column "m""#, "22P02"),
            (r#"invalid input syntax for type bigint: "a"" canceling statement ""b" for column "m""#, "22P02"),
            (r#"value "x"" is locked by transaction ""y" is out of range for type bigint"#, "22003"),
        ] {
            assert_eq!(sqlstate_for(message), code, "{message:?}");
        }
    }

    /// The value messages double a value's own double quotes, so a stored
    /// or bound value no statement spells stays inside its span.
    #[test]
    fn a_value_message_keeps_the_value_in_its_quotes() {
        use crate::core::db_type::DbType;
        for words in ["could not serialize access", "deadlock detected", "canceling statement", "is locked by transaction"] {
            for ty in [DbType::I64, DbType::I32, DbType::F64, DbType::DECIMAL, DbType::DATE, DbType::ARRAY] {
                let message = crate::core::value_codec::refusal_message(&ty, &format!(r#"'a" {words} "b'"#));
                let code = sqlstate_for(&message);
                assert!(!code.starts_with("40") && !code.starts_with("57") && code != "55P03", "{ty:?}: {message} -> {code}");
            }
        }
    }

    /// When blanking leaves nothing recognisable, an integrity phrase of the
    /// engine's own stands, and one wholly inside the client's text does not.
    #[test]
    fn an_integrity_phrase_counts_only_outside_the_clients_text() {
        // The engine's phrase overlapping a client text: its own words stand.
        let stmt = r#"INSERT INTO su VALUES (2, 1, 'unique column "n"')"#;
        assert_eq!(sqlstate_in(r#"duplicate value for UNIQUE column "n" (row 1 already holds it)"#, stmt), "23505");
        let stmt = r#"INSERT INTO child VALUES (1, '"child" violates foreign', 5)"#;
        let message = r#"insert or update on table "child" violates foreign key constraint "fk": key (p)=(5) is not present"#;
        assert_eq!(sqlstate_in(message, stmt), "23503");
        // The phrase wholly inside the client's text, echoed unescaped by a
        // message that is otherwise nothing: not an integrity violation.
        for (stmt, message) in [
            (r#"SELECT 'x" duplicate key value "y' FROM t"#, r#"internal: 'x" duplicate key value "y' broke"#),
            (r#"SELECT 'a" violates check constraint "b' FROM t"#, r#"internal: 'a" violates check constraint "b' broke"#),
            (r#"SELECT "c' duplicate value for unique 'd" FROM t"#, r#"internal: "c' duplicate value for unique 'd" broke"#),
        ] {
            assert_eq!(sqlstate_in(message, stmt), "XX000", "{stmt}: {message}");
        }
    }

    /// A name or fragment echoed as written, its own quotes unescaped: the
    /// statement's quote-holding texts are blanked before classifying, and
    /// the engine's own words are not.
    #[test]
    fn a_client_text_holding_a_quote_does_not_choose_the_sqlstate() {
        let stmt = r#"UPDATE pt SET "x' deadlock detected 'y" = 1"#;
        let message = "column 'x' deadlock detected 'y' does not exist";
        assert_eq!(sqlstate_for(message), "40P01", "the case this guards no longer arises");
        assert_ne!(sqlstate_in(message, stmt), "40P01");
        for (stmt, message) in [
            (r#"SELECT * FROM pt ORDER BY "x' canceling statement 'y""#,
             "ORDER BY term 'x' canceling statement 'y' is not a column"),
            (r#"WITH w AS (SELECT "x' could not serialize access 'y" FROM pt) SELECT * FROM w"#,
             r#"the WITH clause 'w' failed: subquery failed: Column '"x' could not serialize access 'y"' not found"#),
            (r#"UPDATE dq SET m = 'a" deadlock detected "b' WHERE id = 1"#,
             r#"invalid input syntax for type bigint: "a" deadlock detected "b" for column "m""#),
            (r#"UPDATE dq SET m = E'a" is locked by transaction "b' WHERE id = 1"#,
             r#"invalid input syntax for type bigint: "a" is locked by transaction "b" for column "m""#),
        ] {
            let code = sqlstate_in(message, stmt);
            assert!(!code.starts_with("40") && !code.starts_with("57") && code != "55P03", "{stmt}: {message} -> {code}");
        }
        // The engine's own failures keep their codes beside quoting text.
        for (stmt, message, code) in [
            ("UPDATE t SET note = 'it''s' WHERE id = 1", "deadlock detected: transaction 5 waits for transaction 9", "40P01"),
            ("UPDATE t SET note = 'it''s' WHERE id = 1", "could not serialize access due to concurrent update", "40001"),
            (r#"UPDATE "a""b" SET n = 1"#, "canceling statement due to statement timeout", "57014"),
            ("UPDATE t SET note = 'x''y'", "row of 't' is locked by transaction 9; the statement that locked it must finish first", "55P03"),
            ("INSERT INTO t VALUES ('o''brien')", r#"duplicate key value violates unique constraint "t_pkey""#, "23505"),
        ] {
            assert_eq!(sqlstate_in(message, stmt), code, "{stmt}: {message}");
        }
    }

    #[test]
    fn engine_failures_map_to_the_codes_drivers_branch_on() {
        for (message, code) in [
            (
                "duplicate value for UNIQUE column \"email\" (row 7 already holds it)",
                "23505",
            ),
            (
                "insert or update on table \"orders\" violates foreign key constraint \"fk\": key (1) is not present in \"users\"",
                "23503",
            ),
            (
                "update or delete on table \"users\" violates foreign key constraint \"fk\" on table \"orders\"",
                "23503",
            ),
            (
                "null value in column \"name\" of relation \"users\" violates not-null constraint",
                "23502",
            ),
            (
                "could not serialize access due to concurrent update of row 3 by transaction 9",
                "40001",
            ),
            // The reclaimed-row guard. PMS keys its read retry on this code, so
            // the phrase and the code are a contract, not an implementation
            // detail — the exact text `EvalError::RowMovedUnderScan` produces.
            (
                "a row was reclaimed while the query was reading it; retry the statement",
                "40001",
            ),
            // A uniqueness conflict with an unfinished write that the replays
            // could not wait out. It reached clients as XX000, which no retry
            // loop treats as retryable.
            (
                "UNIQUE column \"k\" is being written by another transaction",
                "40001",
            ),
            (
                "UNIQUE constraint users_email_live (email) is being written by another transaction",
                "40001",
            ),
            ("relation 'nope' does not exist", "42P01"),
            ("Table not found", "42P01"),
            ("column 'nope' does not exist", "42703"),
            ("operator does not exist: date = text", "42883"),
            (
                "could not compile the query plan: operator does not exist: jsonb = integer",
                "42883",
            ),
            ("Table already exists", "42P07"),
            ("column 'x' already exists", "42701"),
            ("constraint 'u' already exists on 'users'", "42710"),
            ("value 300 is out of range for type U8", "22003"),
            ("permission denied: CREATE ROLE requires superuser", "42501"),
            ("NOT LIKE is not supported yet", "0A000"),
            ("GROUP BY position 3 is not in the select list, which has 2 item(s)", "42P10"),
            ("ORDER BY position 0 is not in the select list, which has 1 item(s)", "42P10"),
            ("ORDER BY position 4 is not in the UNION's result", "42P10"),
            ("'FOR UPDATE NOWAIT SKIP LOCKED' is not a supported locking clause", "0A000"),
            (
                "unexpected Ident(\"x\") after the end of the expression",
                "42601",
            ),
            ("something nobody anticipated", "XX000"),
            (
                "could not commit: the rows written could not be made durable (could not \
                 reserve transaction ids from 9 in /d/db_transactions.next (the disk is full): \
                 No space left on device (os error 28). Transaction 9 was rolled back: \
                 committed under an id that is not reserved, its rows would be taken as \
                 another transaction's after a restart)",
                "53100",
            ),
            (
                "could not reserve transaction ids from 9 in /d/db_transactions.next: \
                 Input/output error (os error 5). Transaction 9 was rolled back",
                "58030",
            ),
        ] {
            assert_eq!(sqlstate_for(message), code, "{message:?}");
        }
    }
}

#[cfg(test)]
mod authorization_tests {
    use super::{Principal, privileged_statement};

    #[test]
    fn administration_is_recognised_regardless_of_case_and_spacing() {
        for (sql, verb) in [
            ("CREATE USER mallory PASSWORD 'x' SUPERUSER", "CREATE ROLE"),
            ("  create\n role r", "CREATE ROLE"),
            ("ALTER USER u PASSWORD 'y'", "ALTER ROLE"),
            ("drop role r;", "DROP ROLE"),
            ("CREATE DATABASE staging", "CREATE DATABASE"),
            ("DROP DATABASE IF EXISTS staging", "DROP DATABASE"),
            (
                "IMPORT DATABASE FROM POSTGRES 'postgresql://x' INTO y",
                "IMPORT DATABASE",
            ),
            ("SET CONFIG filter.max_f = 14", "SET CONFIG"),
            ("SET FILTER max_f = 14", "SET FILTER"),
            ("RESET FILTER", "SET FILTER"),
            ("BACKUP DATABASE", "BACKUP"),
            ("RESTORE DATABASE FROM S3 TO '/etc'", "RESTORE"),
            ("STANDBY FOLLOW DATABASE shop FROM S3 PREFIX 'p'", "STANDBY"),
            ("standby promote shop", "STANDBY"),
            ("SHOW STANDBY STATUS", "STANDBY"),
            ("STORAGE ADD LOCATION '/mnt/x'", "STORAGE"),
            ("REPLICATION ENABLE", "REPLICATION"),
            ("KV FLUSHALL", "KV FLUSHALL"),
            ("kv save", "KV SAVE"),
            ("KV BGSAVE", "KV SAVE"),
            ("KV CONFIG SET maxmemory 1gb", "KV CONFIG"),
            ("KV CONFIG RESETSTAT", "KV CONFIG"),
        ] {
            assert_eq!(privileged_statement(sql), Some(verb), "{sql:?}");
        }
    }

    #[test]
    fn reading_state_and_ordinary_statements_are_not_administration() {
        for sql in [
            "SHOW BACKUPS",
            "SHOW STORAGE LOCATIONS",
            "SHOW REPLICATION STATS",
            "SHOW CONFIG",
            "SHOW FILTER",
            "KV CONFIG GET maxmemory",
            "KV GET session:1",
            "KV FLUSHDB",
            "SET search_path TO public",
            "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
            "SELECT * FROM roles",
            "CREATE TABLE users (id INT)",
            "DROP TABLE users",
            "INSERT INTO t VALUES (1)",
            "VACUUM",
            "",
        ] {
            assert_eq!(privileged_statement(sql), None, "{sql:?}");
        }
    }

    #[test]
    fn only_a_superuser_administers() {
        let trusted = Principal {
            name: "anyone".into(),
            superuser: false,
            authenticated: false,
        };
        let admin = Principal {
            name: "root".into(),
            superuser: true,
            authenticated: true,
        };
        let user = Principal {
            name: "app".into(),
            superuser: false,
            authenticated: true,
        };
        // Under `trust` a session is what its role is (`auth::trust_login`
        // sets `superuser`), never an administrator by having proved nothing.
        assert!(!trusted.may_administer(), "trust is not administration");
        assert!(admin.may_administer());
        assert!(!user.may_administer());
    }
}

#[cfg(test)]
mod command_tag_tests {
    #[test]
    fn an_integer_is_never_rendered_as_the_ascii_its_bytes_spell() {
        // Reported from the console: a table's `id` column showed `05`, `15`,
        // `25` … in the middle of a page of five-digit ids. 13616 is 0x3530,
        // whose little-endian bytes are 0x30 0x35 — ASCII "05". The renderer
        // consulted that spelling before decoding the integer, so any value
        // whose bytes happen to be ASCII digits came back as text. It affects
        // the plainest values there are: 48 rendered as "0" and 57 as "9".
        for value in [
            0i32, 1, 47, 48, 49, 53, 57, 58, 12336, 12337, 13616, 13625, 14649, 65536,
        ] {
            assert_eq!(
                format_column_text(DbType::I32, &value.to_le_bytes()),
                Some(value.to_string()),
                "i32 {} rendered wrongly",
                value
            );
        }
        for value in [48i64, 57, 3472328296227680304] {
            assert_eq!(
                format_column_text(DbType::I64, &value.to_le_bytes()),
                Some(value.to_string()),
                "i64 {} rendered wrongly",
                value
            );
        }
        // A single byte holding ASCII '0' is the number 48, not the digit 0.
        assert_eq!(
            format_column_text(DbType::I8, &[b'0']),
            Some("48".to_string())
        );
    }

    #[test]
    fn a_value_stored_as_text_is_still_read_when_its_width_does_not_match() {
        // The ASCII path exists for values written as decimal text rather than
        // encoded; it stays reachable, just no longer ahead of the type.
        assert_eq!(
            format_column_text(DbType::I32, b"123"),
            Some("123".to_string())
        );
        assert_eq!(
            format_column_text(DbType::I64, b"4567"),
            Some("4567".to_string())
        );
    }

    use super::*;

    /// A migration runner reads the tag back to confirm which statement ran, so
    /// DDL must not all report `OK`.
    #[test]
    fn ddl_reports_the_statement_that_ran() {
        assert_eq!(command_tag(PurposeKind::CreateTable, None), "CREATE TABLE");
        assert_eq!(command_tag(PurposeKind::CreateTableAs, Some(3)), "SELECT 3");
        assert_eq!(command_tag(PurposeKind::CreateTableAs, None), "CREATE TABLE AS");
        assert_eq!(command_tag(PurposeKind::DropTable, None), "DROP TABLE");
        assert_eq!(command_tag(PurposeKind::AlterTable, None), "ALTER TABLE");
        assert_eq!(command_tag(PurposeKind::CreateIndex, None), "CREATE INDEX");
        assert_eq!(command_tag(PurposeKind::DropIndex, None), "DROP INDEX");
        assert_eq!(command_tag(PurposeKind::Vacuum, None), "VACUUM");
    }

    #[test]
    fn dml_carries_the_row_count() {
        assert_eq!(command_tag(PurposeKind::InsertRow, Some(1)), "INSERT 0 1");
        assert_eq!(command_tag(PurposeKind::UpdateRow, Some(7)), "UPDATE 7");
        assert_eq!(command_tag(PurposeKind::DeleteRow, Some(0)), "DELETE 0");
    }

    /// The engine does not always report a count. A tag of the right shape with
    /// a zero count is still parseable by a client; `OK` is not.
    #[test]
    fn a_missing_count_still_produces_a_well_formed_tag() {
        assert_eq!(command_tag(PurposeKind::InsertRow, None), "INSERT 0 0");
        assert_eq!(command_tag(PurposeKind::UpdateRow, None), "UPDATE 0");
        assert_eq!(command_tag(PurposeKind::DeleteRow, None), "DELETE 0");
    }

    /// A row count on a DDL tag would be malformed — PostgreSQL sends none.
    #[test]
    fn ddl_never_carries_a_count() {
        assert_eq!(
            command_tag(PurposeKind::CreateTable, Some(3)),
            "CREATE TABLE"
        );
        assert_eq!(command_tag(PurposeKind::AlterTable, Some(3)), "ALTER TABLE");
    }
}

/// Renders a float the way PostgreSQL does (`value_codec::pg_float8_text`).
///
/// Rust writes the non-finite values as `inf`, `-inf` and `NaN`; PostgreSQL
/// writes `Infinity`, `-Infinity` and `NaN`, and that is what a client parses.
/// A driver handed `inf` for a `float8` rejects the row — the value was right
/// and unreadable, which is the worst combination. And Rust never writes an
/// exponent, so `1e20` went out as `100000000000000000000` and `1e-7` as
/// `0.0000001`, where PostgreSQL sends `1e+20` and `1e-07`.
fn format_float(value: f64) -> String {
    crate::core::value_codec::pg_float8_text(value)
}

/// The same, at single precision (`value_codec::pg_float4_text`).
fn format_float_32(value: f32) -> String {
    crate::core::value_codec::pg_float4_text(value)
}

#[cfg(test)]
mod describe_placeholder_tests {
    use super::{has_placeholder, substitute_placeholders};

    #[test]
    fn a_statement_describe_substitutes_its_placeholders() {
        // `Describe(statement)` arrives before any `Bind`, so the SQL still
        // holds `$1` and does not parse. The describe then answered `NoData`,
        // and a driver caching the statement's column list cached *no columns*:
        // every read came back with the right values under no resolvable
        // names, which sea-orm reports as a model whose fields are all null.
        let sql = "SELECT id, key FROM t WHERE key = $1 LIMIT 1";
        assert!(has_placeholder(sql));
        assert_eq!(
            substitute_placeholders(sql, "NULL"),
            "SELECT id, key FROM t WHERE key = NULL LIMIT 1"
        );
        assert_eq!(
            substitute_placeholders(sql, "'1'"),
            "SELECT id, key FROM t WHERE key = '1' LIMIT 1"
        );
    }

    #[test]
    fn a_placeholder_past_the_ninth_is_replaced_whole() {
        // `$10` is one placeholder, not `$1` followed by a `0`.
        assert_eq!(
            substitute_placeholders("SELECT a FROM t WHERE b = $10", "1"),
            "SELECT a FROM t WHERE b = 1"
        );
    }

    #[test]
    fn a_dollar_inside_a_literal_is_data() {
        // Otherwise a row holding '$1' had its own text rewritten.
        let sql = "SELECT a FROM t WHERE b = '$1' AND c = $2";
        assert!(has_placeholder(sql));
        assert_eq!(
            substitute_placeholders(sql, "9"),
            "SELECT a FROM t WHERE b = '$1' AND c = 9"
        );
    }

    #[test]
    fn a_statement_without_placeholders_is_left_alone() {
        let sql = "SELECT a FROM t WHERE b = 'x'";
        assert!(!has_placeholder(sql));
        assert_eq!(substitute_placeholders(sql, "NULL"), sql);
    }

    #[test]
    fn a_bare_dollar_is_not_a_placeholder() {
        assert!(!has_placeholder("SELECT price$ FROM t"));
    }
}

#[cfg(test)]
mod setting_tests {
    use super::*;

    /// The spellings clients actually send. `SET x = v`, `SET x TO v`, with and
    /// without `SESSION`/`LOCAL`, quoted or bare, and with a trailing `;`.
    #[test]
    fn the_spellings_a_client_sends_are_all_recognised() {
        for stmt in [
            "set synchronous_commit = off",
            "set synchronous_commit=off",
            "set synchronous_commit to off",
            "set session synchronous_commit = off",
            "set local synchronous_commit = off",
            "set synchronous_commit = 'off';",
        ] {
            let parsed = strip_setting(stmt, "synchronous_commit")
                .unwrap_or_else(|| panic!("not recognised: {}", stmt))
                .unwrap_or_else(|| panic!("read as a reset: {}", stmt));
            assert_eq!(
                crate::parse_synchronous_commit(&parsed),
                Some(false),
                "{} did not read as off",
                stmt
            );
        }
    }

    /// `RESET` and `= DEFAULT` both mean "follow the server again", which is a
    /// different answer from "off" and must not be confused with it.
    #[test]
    fn reset_and_default_ask_to_follow_the_server() {
        assert_eq!(
            strip_setting("reset synchronous_commit", "synchronous_commit"),
            Some(None)
        );
        assert_eq!(
            strip_setting("set synchronous_commit = default", "synchronous_commit"),
            Some(None)
        );
    }

    /// A key that merely starts with this one's name is a different key. Without
    /// the guard for it, `SET synchronous_commit_timeout = 5` would be swallowed
    /// here and silently change durability instead.
    #[test]
    fn a_longer_key_that_starts_the_same_is_not_this_one() {
        assert_eq!(
            strip_setting("set synchronous_commit_timeout = 5", "synchronous_commit"),
            None
        );
        assert_eq!(
            strip_setting("reset synchronous_commit_timeout", "synchronous_commit"),
            None
        );
    }

    #[test]
    fn other_statements_are_left_alone() {
        for stmt in [
            "select 1",
            "set search_path = public",
            "show synchronous_commit",
            "set transaction isolation level serializable",
        ] {
            assert_eq!(
                strip_setting(stmt, "synchronous_commit"),
                None,
                "claimed: {}",
                stmt
            );
        }
    }
}

/// Statement families whose rows belong to no relation must be describable.
///
/// The failure this guards is silent and one-sided: `Execute` sends the rows
/// whatever happens, so the row *count* is right and only the field list is
/// missing. `psql` never sees it — the simple query path serialises the columns
/// from the same `Rows` — while every extended-protocol client (sqlx, sea-orm,
/// and so any Rust client) reads `column_names()` as `[]` and fails every
/// `try_get`. It reached a user as "rows=2, first_cols=Some([])".
#[cfg(test)]
mod describe_rowless_family_tests {
    use super::describe_query;
    use crate::core::database::Database;
    use rclite::Arc;

    async fn open() -> (tempfile::TempDir, Arc<Database>) {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = Arc::new(
            Database::new_named(&dir.path().to_string_lossy(), false, "describetests").await,
        );
        (dir, db)
    }

    #[cfg(feature = "s3_backup")]
    #[tokio::test(flavor = "multi_thread")]
    async fn show_backups_describes_its_columns() {
        let (_dir, db) = open().await;

        let (fields, is_select) = describe_query(&db, "SHOW BACKUPS")
            .await
            .expect("describe failed")
            .expect("SHOW BACKUPS described as returning no columns");

        assert!(
            is_select,
            "SHOW BACKUPS returns rows, so it must describe as a select"
        );
        let names: Vec<&str> = fields.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(
            names,
            vec![
                "kind",
                "id",
                "created_at",
                "start_lsn",
                "end_lsn",
                "uncompressed_bytes",
                "compressed_bytes",
                "detail",
            ],
            "the described columns must be the ones the executor emits"
        );
    }

    #[cfg(feature = "s3_backup")]
    #[tokio::test(flavor = "multi_thread")]
    async fn restore_describes_its_columns() {
        let (_dir, db) = open().await;

        let (fields, is_select) =
            describe_query(&db, "RESTORE DATABASE FROM S3 TO '/tmp/describe-only'")
                .await
                .expect("describe failed")
                .expect("RESTORE described as returning no columns");

        assert!(is_select);
        assert_eq!(fields.first().map(|(name, _)| name.as_str()), Some("snapshot_id"));
    }

    /// A counted statement is *correctly* undescribable — it reports a count,
    /// not rows, and `NoData` is the honest answer. Pinned so that a future fix
    /// to the two above does not "fix" these into claiming columns they never
    /// send.
    #[cfg(feature = "s3_backup")]
    #[tokio::test(flavor = "multi_thread")]
    async fn the_counted_backup_statements_describe_as_no_rows() {
        let (_dir, db) = open().await;

        for sql in ["BACKUP DATABASE", "BACKUP WAL", "BACKUP PRUNE"] {
            let described = describe_query(&db, sql).await.expect("describe failed");
            assert!(
                described.is_none() || !described.unwrap().1,
                "{sql} reports a count, so it must not describe as returning rows"
            );
        }
    }

    /// The sibling families, which were fixed when this bug class was first
    /// found. Here so that the next one to grow a statement surface is caught
    /// by a test that already names the trap.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_other_rowless_families_still_describe() {
        let (_dir, db) = open().await;

        let mut cases: Vec<&str> = vec!["SHOW REPLICATION"];
        if cfg!(feature = "storage_pools") {
            cases.push("SHOW STORAGE");
        }

        for sql in cases {
            let (fields, is_select) = describe_query(&db, sql)
                .await
                .expect("describe failed")
                .unwrap_or_else(|| panic!("{sql} described as returning no columns"));
            assert!(is_select, "{sql}");
            assert!(
                !fields.is_empty(),
                "{sql} described with an empty column list"
            );
        }
    }
}

#[cfg(test)]
mod union_widening_tests {
    use super::*;

    async fn open() -> (tempfile::TempDir, Arc<Database>) {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = Arc::new(Database::new_named(&dir.path().to_string_lossy(), false, "uniontests").await);
        for sql in [
            "CREATE TABLE t32 (id INT, name TEXT, n INT)",
            "CREATE TABLE t64 (a BIGINT, b BIGINT, c BIGINT, d BIGINT)",
        ] {
            let purpose = recognize_query_purpose(sql).expect(sql);
            crate::core::rql::executor::execute(purpose, db.clone()).await;
        }
        (dir, db)
    }

    /// A prepared `LIMIT $1` is first described with the stand-in `LIMIT
    /// NULL`, which `split_union` refuses. The widening was read only from a
    /// split that succeeded, so this text kept the first branch's `int`, while
    /// the statement executed with a bound number is widened to `bigint`. Only
    /// the stand-in being refused further up kept that from the wire.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_unreadable_union_tail_still_widens() {
        let (_dir, db) = open().await;
        for sql in [
            "SELECT n FROM t32 UNION SELECT d FROM t64 ORDER BY 1 LIMIT NULL",
            "SELECT n FROM t32 UNION SELECT d FROM t64 ORDER BY 1 LIMIT 10 OFFSET NULL",
        ] {
            let fields = vec![("n".to_string(), DbType::I32)];
            let widened = widen_union_fields(&db, sql, &[], fields).await.expect(sql);
            assert_eq!(widened, vec![("n".to_string(), DbType::I64)], "{sql}");
        }
    }

    /// A `*` is several columns, so the items after it are not at the
    /// positions their places in the list say. `SELECT *, n FROM t32` was
    /// typed `[?, int]`, and paired with `t64`'s second column that widened
    /// output column 1, `name`, a text column, to `bigint`. PostgreSQL 17
    /// refuses the `UNION` itself, as text and bigint, and so does this.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_star_does_not_shift_the_widening_onto_another_column() {
        let (_dir, db) = open().await;
        assert_eq!(crate::core::rql::cte::declared_item_types("SELECT *, n FROM t32", &db), vec![]);
        assert_eq!(
            crate::core::rql::cte::declared_item_types("SELECT n, *, id FROM t32", &db),
            vec![Some(DbType::I32)],
            "the items before the `*` are where they say",
        );
        let branches: Vec<String> =
            crate::core::rql::join::union_branches("SELECT *, n FROM t32 UNION ALL SELECT a, b, c, d FROM t64")
                .expect("a UNION");
        // The items after the `*` are typed slot for slot now that the
        // engine reads `*` beside other items: `name`, the text column, is
        // at position 1 and is not widened; the integers around it are.
        // The statement itself is refused when its rows meet, as text and
        // bigint (`set_ops::Combined::same_families`; compat
        // `set_operation_type_families`).
        let widened = crate::core::rql::set_ops::widened_branch_integers(&branches, &db, &[]);
        assert_eq!(widened, vec![Some(DbType::I64), None, Some(DbType::I64), Some(DbType::I64)]);
    }
}

#[cfg(all(test, feature = "storage_pools"))]
mod cross_dir_commit_order_tests {
    use super::*;
    use crate::core::storage::LocationRole;
    use crate::core::sync_audit;

    async fn run<S: AsyncRead + AsyncWrite + Unpin>(
        db: &Arc<Database>,
        state: &mut SessionState,
        stream: &mut S,
        sql: &str,
    ) {
        Box::pin(execute_single_statement(db, state, stream, sql, &[], false))
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    /// Reruns allowed when the log writer's round takes a commit's sync.
    const MAX_ATTEMPTS: usize = 5;

    /// Log syncs of `watch`'s directory since the last call: those issued
    /// from this thread, and those from any other.
    fn log_syncs(watch: &sync_audit::Watch) -> (usize, usize) {
        let me = std::thread::current().id();
        let logs: Vec<_> = watch
            .take_events()
            .into_iter()
            .filter(|e| e.tag == "wal.log")
            .collect();
        let here = logs.iter().filter(|e| e.thread == me).count();
        (here, logs.len() - here)
    }

    /// Whether a commit's sync of `watch`'s log was seen on this thread.
    /// `None` when it was not but another thread synced that log in the
    /// window — the log writer, whose round leaves the commit's sync nothing
    /// to do and so records nothing: inconclusive, to be rerun. Panics with
    /// `what` when nothing synced it at all.
    fn commit_synced_here(
        watch: &sync_audit::Watch,
        earlier_foreign: usize,
        what: &str,
    ) -> Option<()> {
        let (here, elsewhere) = log_syncs(watch);
        if here > 0 {
            return Some(());
        }
        assert!(earlier_foreign + elsewhere > 0, "{what}");
        None
    }

    /// `COMMIT` and an autocommit statement whose CTE writes both sync the
    /// other storage locations before the commit, also under
    /// `synchronous_commit = off`. Nothing else on the session's thread syncs
    /// those logs in that mode (the root's sync is skipped, which is checked at
    /// `COMMIT`), so a sync seen here can only be
    /// `commit_written_transaction`'s. Once
    /// committed, any session's root flush can make the outcome durable, and it
    /// must not get there ahead of the rows: the crash-image tests in
    /// `core::database::cross_dir_commit_tests` show what this order buys.
    ///
    /// The process-wide log writer syncs every log on a timer. A round landing
    /// between a write and its commit makes the commit's sync a no-op, which
    /// records nothing, so such an attempt is rerun instead of being read as a
    /// missing sync; if every attempt is disturbed the test proves nothing and
    /// says so rather than failing.
    #[tokio::test(flavor = "multi_thread")]
    async fn commits_sync_other_locations_first_without_waiting() {
        let _ = crate::MAX_PERMITS_THREADS.set(4);
        let _ = crate::BATCH_SIZE.set(10_000);
        let base = tempfile::tempdir().unwrap();
        let root = base.path().join("root");
        let disk = base.path().join("disk");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir_all(&disk).unwrap();
        let root_s = root.to_string_lossy().into_owned();
        let disk_s = disk.to_string_lossy().into_owned();

        let db = Arc::new(Database::new_named(&root_s, false, "pgcrossdir").await);
        db.storage
            .add_location(&disk_s, LocationRole::Primary, 1, true)
            .unwrap();
        db.storage.pin("pg_disk", &disk_s).unwrap();

        let catalog = DatabaseCatalog::single(db.clone());
        let auth = AuthConfig {
            method: crate::auth::AuthMethod::Trust,
            ..AuthConfig::default()
        };
        let principal = Principal {
            name: "rasterized".to_string(),
            // `trust` on a database with no roles: the bootstrap session.
            superuser: true,
            authenticated: false,
        };
        let mut state = SessionState::new(
            catalog,
            db.name.clone(),
            auth,
            principal,
            ConnectionLimits::default(),
        );
        // Large enough for every reply, so nothing has to drain it meanwhile.
        let (mut server, mut client) = tokio::io::duplex(1 << 20);

        run(&db, &mut state, &mut server, "CREATE TABLE pg_disk (id INT, label TEXT)").await;
        assert!(
            disk.join("pg_disk.db").exists(),
            "the table is not on the second location, so there is nothing to test"
        );
        // Reserves a chunk of row ids now, a write that syncs the second
        // location's log by itself and would otherwise land inside a statement
        // below and pass for the commit's sync.
        run(&db, &mut state, &mut server, "INSERT INTO pg_disk (id, label) VALUES (0, 'warm_disk')").await;
        state.synchronous_commit = Some(false);
        let root_watch = sync_audit::watch(&root);
        let disk_watch = sync_audit::watch(&disk);

        // An explicit block. A foreign sync during the INSERT counts too: it
        // may land after the row and before COMMIT.
        let mut confirmed = false;
        for attempt in 1..=MAX_ATTEMPTS {
            let _ = (log_syncs(&root_watch), log_syncs(&disk_watch));
            run(&db, &mut state, &mut server, "BEGIN").await;
            let insert =
                format!("INSERT INTO pg_disk (id, label) VALUES ({attempt}, 'block_disk')");
            run(&db, &mut state, &mut server, &insert).await;
            let _ = log_syncs(&root_watch);
            let (_, during_insert) = log_syncs(&disk_watch);
            run(&db, &mut state, &mut server, "COMMIT").await;
            assert_eq!(
                log_syncs(&root_watch).0,
                0,
                "synchronous_commit = off still synced the root log at COMMIT, so this \
                 test cannot tell the pre-commit sync from the post-commit one"
            );
            if commit_synced_here(
                &disk_watch,
                during_insert,
                "COMMIT committed a write to the second location without syncing that \
                 location's log first",
            )
            .is_some()
            {
                confirmed = true;
                break;
            }
            eprintln!("COMMIT: attempt {attempt} disturbed by a background sync");
        }
        if !confirmed {
            eprintln!("COMMIT: every attempt was disturbed by a background sync");
        }

        // An autocommit statement that writes through a CTE, which pgwire
        // commits itself rather than through the executor. The root is not
        // checked here: dropping the CTE's temporary relation syncs the root's
        // catalogue whatever the commit does.
        let mut confirmed = false;
        for attempt in 1..=MAX_ATTEMPTS {
            let _ = log_syncs(&disk_watch);
            let cte = format!(
                "WITH d AS (INSERT INTO pg_disk (id, label) VALUES ({}, 'cte_disk') \
                 RETURNING id) SELECT id FROM d",
                100 + attempt
            );
            run(&db, &mut state, &mut server, &cte).await;
            if commit_synced_here(
                &disk_watch,
                0,
                "a writing CTE committed to the second location without syncing that \
                 location's log first",
            )
            .is_some()
            {
                confirmed = true;
                break;
            }
            eprintln!("CTE: attempt {attempt} disturbed by a background sync");
        }
        if !confirmed {
            eprintln!("CTE: every attempt was disturbed by a background sync");
        }

        // Both statements really committed and none failed.
        run(&db, &mut state, &mut server, "SELECT label FROM pg_disk").await;
        drop(state);
        drop(server);
        let mut bytes = Vec::new();
        tokio::io::AsyncReadExt::read_to_end(&mut client, &mut bytes)
            .await
            .unwrap();
        let mut rest = &bytes[..];
        while rest.len() >= 5 {
            let len = i32::from_be_bytes(rest[1..5].try_into().unwrap()) as usize;
            assert_ne!(
                rest[0],
                b'E',
                "a statement failed: {}",
                String::from_utf8_lossy(&rest[5..1 + len])
            );
            rest = &rest[1 + len..];
        }
        let text = String::from_utf8_lossy(&bytes);
        assert!(
            text.contains("block_disk") && text.contains("cte_disk"),
            "a commit did not take effect"
        );

        drop(root_watch);
        drop(disk_watch);
        drop(db);
        crate::core::wal::remove_for(&root_s);
        crate::core::wal::remove_for(&disk_s);
    }
}

/// The wire side of the index store's clean points (slice B13):
/// `rdb_index_checkpoint` parsed and described, and shutdown ending a
/// session that sits idle inside a block that wrote.
#[cfg(test)]
mod index_store_wire_tests {
    use super::*;

    #[test]
    fn rdb_index_checkpoint_parses_its_one_argument() {
        let ok = |s: &str| parse_index_checkpoint(s).map(|r| r.unwrap());
        assert_eq!(ok("SELECT rdb_index_checkpoint('t')"), Some("t".to_string()));
        assert_eq!(ok("select RDB_INDEX_CHECKPOINT( 'a.b'::regclass );"), Some("a.b".to_string()));
        assert_eq!(ok("SELECT rdb_index_checkpoint('\"Mixed\"')"), Some("Mixed".to_string()));
        assert_eq!(ok("SELECT rdb_index_checkpoint('it''s')"), Some("it's".to_string()));
        assert!(matches!(parse_index_checkpoint("SELECT rdb_index_checkpoint(t)"), Some(Err(_))));
        assert_eq!(parse_index_checkpoint("SELECT rdb_index_checkpoints('t')"), None);
        assert_eq!(parse_index_checkpoint("SELECT 1"), None);
        // rdb_index_check (B18): the same argument rules; neither function
        // name matches the other.
        let check = |s: &str| parse_index_check(s).map(|r| r.unwrap());
        assert_eq!(check("SELECT rdb_index_check('t')"), Some("t".to_string()));
        assert_eq!(check("select RDB_INDEX_CHECK('t'::regclass);"), Some("t".to_string()));
        assert_eq!(check("SELECT rdb_index_check('\"Mixed\"')"), Some("Mixed".to_string()));
        assert!(matches!(parse_index_check("SELECT rdb_index_check(t)"), Some(Err(_))));
        assert_eq!(parse_index_check("SELECT rdb_index_checkpoint('t')"), None);
        assert_eq!(parse_index_checkpoint("SELECT rdb_index_check('t')"), None);
        assert_eq!(parse_index_checkpoint("SELECT é"), None);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn rdb_index_checkpoint_describes_its_row() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::try_new_named(&dir.path().to_string_lossy(), false, "pg_ckpt_describe").await.unwrap());
        let (fields, is_select) = describe_query(&db, "SELECT rdb_index_checkpoint('t')")
            .await
            .unwrap()
            .expect("described as returning no columns");
        assert!(is_select);
        assert_eq!(fields, vec![("rdb_index_checkpoint".to_string(), DbType::STRING)]);
        drop(db);
        crate::core::wal::remove_for(&dir.path().to_string_lossy());
    }

    async fn send_query<S: AsyncWrite + Unpin>(client: &mut S, sql: &str) {
        let mut frame = vec![b'Q'];
        frame.extend_from_slice(&((4 + sql.len() + 1) as i32).to_be_bytes());
        frame.extend_from_slice(sql.as_bytes());
        frame.push(0);
        client.write_all(&frame).await.unwrap();
    }

    /// Frames up to and including the next `ReadyForQuery`, or to the end
    /// of the stream: `(tag, payload)`.
    async fn frames<S: AsyncRead + Unpin>(client: &mut S) -> Vec<(u8, Vec<u8>)> {
        let mut out = Vec::new();
        loop {
            let mut head = [0u8; 5];
            if client.read_exact(&mut head).await.is_err() {
                return out;
            }
            let len = i32::from_be_bytes(head[1..5].try_into().unwrap()) as usize;
            let mut payload = vec![0u8; len - 4];
            client.read_exact(&mut payload).await.unwrap();
            let done = head[0] == b'Z';
            out.push((head[0], payload));
            if done {
                return out;
            }
        }
    }

    /// §3 Shutdown (RV17): once the server ends its sessions, one sitting
    /// idle in a block that wrote a table is ended with 57P01 and its block
    /// rolled back, so its ticket is given back and the table's mandatory
    /// seal publishes instead of waiting `seal_timeout` for it.
    #[tokio::test(flavor = "multi_thread")]
    async fn shutdown_ends_an_idle_in_transaction_session_and_frees_its_ticket() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::try_new_named(&dir.path().to_string_lossy(), false, "pg_shutdown").await.unwrap());
        let catalog = DatabaseCatalog::single(db.clone());
        let auth = AuthConfig {
            method: crate::auth::AuthMethod::Trust,
            ..AuthConfig::default()
        };
        let principal = Principal {
            name: "rasterized".to_string(),
            // `trust` on a database with no roles: the bootstrap session.
            superuser: true,
            authenticated: false,
        };
        // A real loopback socket: the shutdown ends a session through it.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let (server, _) = listener.accept().await.unwrap();
        let mut server = PgSock::Tcp(server);
        let sessions = SessionsEnd::register(&catalog);
        let entry = sessions.admit(&server).expect("the socket is registered");
        let session_db = db.clone();
        let session = tokio::spawn(async move {
            let _entry = entry;
            let mut state = SessionState::new(catalog, session_db.name.clone(), auth, principal, ConnectionLimits::default());
            run_message_loop_inner(&session_db, &mut state, &mut server).await
        });
        for sql in [
            "CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT)",
            "BEGIN",
            "INSERT INTO t (id, v) VALUES (1, 1)",
        ] {
            send_query(&mut client, sql).await;
            let got = frames(&mut client).await;
            assert!(!got.iter().any(|(tag, _)| *tag == b'E'), "{sql} failed: {got:?}");
        }
        let t = db.table_for_tests("t").unwrap();
        assert!(t.gate().word().load().count() > 0, "the block holds no ticket on t");
        sessions.end_all();
        let ended = tokio::time::timeout(Duration::from_secs(5), session).await;
        assert!(ended.is_ok(), "an idle-in-transaction session outlived the shutdown signal");
        let fatal = frames(&mut client).await;
        assert!(
            fatal.iter().any(|(tag, p)| *tag == b'E' && String::from_utf8_lossy(p).contains("57P01")),
            "no 57P01: {fatal:?}"
        );
        assert_eq!(t.gate().word().load().count(), 0, "the ended block's ticket is still held");
        let started = std::time::Instant::now();
        let outcome = t.seal_snapshot(crate::core::index_store::gate_word::SealKind::Mandatory).await;
        assert!(outcome.is_clean(), "{}", outcome.describe());
        assert!(started.elapsed() < Duration::from_secs(3), "the seal waited for a ticket");
        drop(t);
        drop(db);
        crate::core::wal::remove_for(&dir.path().to_string_lossy());
    }

    /// A statement whose Sync never came, in a session the shutdown ends
    /// (its read half shut, its write half open, so no peer watch fires):
    /// PostgreSQL commits only at the Sync, so the statement is rolled back
    /// with the session. Autocommitted, the INSERT of a batch cut off after
    /// its first Execute was kept (`read_ahead`'s end of input).
    #[tokio::test(flavor = "multi_thread")]
    async fn shutdown_rolls_back_a_statement_whose_sync_never_came() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::try_new_named(&dir.path().to_string_lossy(), false, "pg_no_sync").await.unwrap());
        let catalog = DatabaseCatalog::single(db.clone());
        let auth = AuthConfig {
            method: crate::auth::AuthMethod::Trust,
            ..AuthConfig::default()
        };
        let principal = Principal {
            name: "rasterized".to_string(),
            // `trust` on a database with no roles: the bootstrap session.
            superuser: true,
            authenticated: false,
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let (server, _) = listener.accept().await.unwrap();
        let mut server = PgSock::Tcp(server);
        let sessions = SessionsEnd::register(&catalog);
        let entry = sessions.admit(&server).expect("the socket is registered");
        let session_db = db.clone();
        let session = tokio::spawn(async move {
            let _entry = entry;
            let mut state = SessionState::new(catalog, session_db.name.clone(), auth, principal, ConnectionLimits::default());
            run_message_loop_inner(&session_db, &mut state, &mut server).await
        });
        send_query(&mut client, "CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT)").await;
        let got = frames(&mut client).await;
        assert!(!got.iter().any(|(tag, _)| *tag == b'E'), "CREATE failed: {got:?}");

        // Parse, Bind, Execute of an INSERT, and no Sync.
        let frame = |tag: u8, body: &[u8]| {
            let mut f = vec![tag];
            f.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
            f.extend_from_slice(body);
            f
        };
        let mut bytes = frame(b'P', b"\0INSERT INTO t (id, v) VALUES (1, 1)\0\0\0");
        bytes.extend(frame(b'B', b"\0\0\0\0\0\0\0\0"));
        bytes.extend(frame(b'E', b"\0\0\0\0\0"));
        client.write_all(&bytes).await.unwrap();
        // Long enough to reach the Execute, which waits for what follows it.
        tokio::time::sleep(Duration::from_millis(300)).await;
        sessions.end_all();
        let ended = tokio::time::timeout(Duration::from_secs(5), session).await;
        assert!(ended.is_ok(), "the session outlived the shutdown signal");

        let mut probe = super::owner_tests::session(&db);
        assert_eq!(
            super::owner_tests::ok(&db, &mut probe, "SELECT id FROM t").await,
            0,
            "a statement whose Sync never came was committed"
        );
        drop(probe);
        drop(db);
        crate::core::wal::remove_for(&dir.path().to_string_lossy());
    }
}

#[cfg(test)]
mod text_template_tests {
    use super::text_template;

    fn t(sql: &str) -> Option<(String, Vec<String>)> {
        text_template(sql)
    }

    #[test]
    fn the_where_clauses_plain_values_become_placeholders() {
        assert_eq!(
            t("SELECT id, name FROM bench WHERE id = 123"),
            Some(("SELECT id, name FROM bench WHERE id = $1".into(), vec!["123".into()]))
        );
        assert_eq!(
            t("SELECT * FROM t WHERE a >= 10 AND b < 2.5 AND s = 'x y'"),
            Some(("SELECT * FROM t WHERE a >= $1 AND b < $2 AND s = $3".into(), vec!["10".into(), "2.5".into(), "'x y'".into()]))
        );
        // Kept as written outside the WHERE clause, so another value there
        // is another template.
        assert_eq!(
            t("SELECT 7, 'k' FROM t WHERE a = 1 ORDER BY a LIMIT 10"),
            Some(("SELECT 7, 'k' FROM t WHERE a = $1 ORDER BY a LIMIT 10".into(), vec!["1".into()]))
        );
    }

    #[test]
    fn the_filters_grouping_parentheses_hold_values_too() {
        // What a query builder writes: every conjunct in parentheses.
        assert_eq!(
            t("SELECT a FROM t WHERE (s = 'x') AND (id = 7) LIMIT 1"),
            Some(("SELECT a FROM t WHERE (s = $1) AND (id = $2) LIMIT 1".into(), vec!["'x'".into(), "7".into()]))
        );
        assert_eq!(
            t("SELECT a FROM t WHERE ((s = 'x') AND (id = 7)) AND NOT (v > 3) OR ( w = 4 )").map(|(s, _)| s).as_deref(),
            Some("SELECT a FROM t WHERE ((s = $1) AND (id = $2)) AND NOT (v > $3) OR ( w = $4 )")
        );
        for (sql, template) in [
            // A list, a call and an operand in parentheses are not groups,
            // inside a group or out of one.
            ("SELECT a FROM t WHERE (id IN (1, 2)) AND (b = 3)", "SELECT a FROM t WHERE (id IN ($1, $2)) AND (b = $3)"),
            ("SELECT a FROM t WHERE (id = abs(1)) AND (b = 3)", "SELECT a FROM t WHERE (id = abs(1)) AND (b = $1)"),
            ("SELECT a FROM t WHERE (id = (1)) AND (b = 3)", "SELECT a FROM t WHERE (id = (1)) AND (b = $1)"),
            // Nor are a join condition's, a HAVING's or a LIMIT's.
            ("SELECT a FROM t JOIN u ON (u.x = 1) WHERE (b = 3)", "SELECT a FROM t JOIN u ON (u.x = 1) WHERE (b = $1)"),
            ("SELECT a FROM t WHERE (b = 3) GROUP BY a HAVING (count(*) > 1)", "SELECT a FROM t WHERE (b = $1) GROUP BY a HAVING (count(*) > 1)"),
            ("SELECT a FROM t WHERE (b = 3) LIMIT (5)", "SELECT a FROM t WHERE (b = $1) LIMIT (5)"),
        ] {
            assert_eq!(t(sql).map(|(s, _)| s).as_deref(), Some(template), "{sql}");
        }
        // A list holding anything but plain values: read as text.
        for sql in [
            "SELECT a FROM t WHERE id IN (1, x) AND b = 3",
            "SELECT a FROM t WHERE id IN (1, -2) AND b = 3",
            "SELECT a FROM t WHERE id IN (1, 2 + 1) AND b = 3",
            "SELECT a FROM t WHERE id IN (1, abs(2)) AND b = 3",
            "SELECT a FROM t WHERE id IN (1, NULL) AND b = 3",
            "SELECT a FROM t WHERE s IN ('a', 'it''s') AND b = 3",
            "SELECT a FROM t WHERE id IN (1, 1e3) AND b = 3",
            "SELECT a FROM t WHERE id IN (1, 2::bigint) AND b = 3",
        ] {
            assert_eq!(t(sql), None, "{sql}");
        }
        // A grouped value beside a subquery in parentheses: read as text.
        assert_eq!(t("SELECT a FROM t WHERE (b = 3) AND (c = (SELECT 1))"), None);
        assert_eq!(t("SELECT a FROM t WHERE (b = 3) AND x IN (SELECT y FROM u)"), None);
    }

    #[test]
    fn what_a_value_could_not_be_stays_in_the_text() {
        for (sql, template) in [
            // Signed, exponent, prefixed, quoted inside, escaped.
            ("SELECT * FROM t WHERE a = -5 AND b = 1", "SELECT * FROM t WHERE a = -5 AND b = $1"),
            ("SELECT * FROM t WHERE a = 1e5 AND b = 1", "SELECT * FROM t WHERE a = 1e5 AND b = $1"),
            ("SELECT * FROM t WHERE a = E'x' AND b = 1", "SELECT * FROM t WHERE a = E'x' AND b = $1"),
            ("SELECT * FROM t WHERE a = 'it''s' AND b = 1", "SELECT * FROM t WHERE a = 'it''s' AND b = $1"),
            ("SELECT * FROM t WHERE a = 'c:\\x' AND b = 1", "SELECT * FROM t WHERE a = 'c:\\x' AND b = $1"),
            // Inside parentheses: a subquery's, a function's, an IN list's.
            ("SELECT * FROM t WHERE a = abs(1) AND b = 3", "SELECT * FROM t WHERE a = abs(1) AND b = $1"),
            ("SELECT * FROM t WHERE a = (SELECT 1) AND b = 3", "SELECT * FROM t WHERE a = (SELECT 1) AND b = $1"),
            // A plain list's values are values; after NOT it is no such list.
            ("SELECT * FROM t WHERE a IN (1, 2) AND b = 3", "SELECT * FROM t WHERE a IN ($1, $2) AND b = $3"),
            ("SELECT * FROM t WHERE s IN ('x','y') AND b = 3", "SELECT * FROM t WHERE s IN ($1,$2) AND b = $3"),
            ("SELECT * FROM t WHERE a NOT IN (1, 2) AND b = 3", "SELECT * FROM t WHERE a NOT IN (1, 2) AND b = $1"),
            // Names holding digits, quoted names, a qualified name.
            ("SELECT * FROM t2 WHERE \"c 1\" = 4 AND x.col9 = 5", "SELECT * FROM t2 WHERE \"c 1\" = $1 AND x.col9 = $2"),
        ] {
            assert_eq!(t(sql).map(|(s, _)| s).as_deref(), Some(template), "{sql}");
        }
    }

    #[test]
    fn statements_it_does_not_read_run_as_text() {
        for sql in [
            "SELECT * FROM t",
            "SELECT * FROM t WHERE a = b",
            "UPDATE t SET a = 1 WHERE b = 2",
            "INSERT INTO t VALUES (1)",
            "WITH x AS (SELECT 1) SELECT * FROM x WHERE a = 1",
            "SELECT * FROM t WHERE a = $1",
            "SELECT * FROM t WHERE a = $$x$$",
            "SELECT * FROM t WHERE a = 1 -- note",
            "SELECT * FROM t /* c */ WHERE a = 1",
            "SELECT * FROM t WHERE a = 'unterminated",
        ] {
            assert_eq!(t(sql), None, "{sql}");
        }
    }

    /// Put back, the values make the statement that was sent.
    #[test]
    fn rendering_the_values_back_gives_the_statement() {
        for sql in [
            "SELECT id, name FROM bench WHERE id = 123",
            "select * from t where a >= 10 and b<2.5 and s='x y' order by a limit 4",
            "SELECT * FROM t WHERE a = -5 AND b = 1 AND c = 'q'",
        ] {
            let (template, values) = t(sql).unwrap();
            let mut back = template.clone();
            for (i, v) in values.iter().enumerate().rev() {
                back = back.replacen(&format!("${}", i + 1), v, 1);
            }
            assert_eq!(back, sql.trim());
        }
    }
}

#[cfg(test)]
mod wire_count_tests {
    use super::*;

    /// Parse and Bind counts are unsigned: 39,000 is 39,000, not -26,536.
    #[test]
    fn a_count_above_32767_reads_as_itself() {
        for n in [0u16, 1, 32_767, 32_768, 39_000, 65_535] {
            let bytes = n.to_be_bytes();
            assert_eq!(read_count_from(&bytes, 0).unwrap(), (n as usize, 2), "{n}");
        }
        assert!(read_count_from(&[1], 0).is_err());
    }

    /// A malformed message answers the client with a FATAL 08P01 naming it;
    /// a socket error is passed on with nothing written.
    #[tokio::test]
    async fn a_malformed_message_is_answered_before_the_close() {
        let mut out: Vec<u8> = Vec::new();
        let e = io::Error::new(io::ErrorKind::InvalidData, "invalid Bind parameter length");
        let back = malformed_message(&mut out, "Bind", e).await;
        assert_eq!(back.kind(), io::ErrorKind::InvalidData);
        assert_eq!(out.first(), Some(&b'E'), "{out:?}");
        let text = String::from_utf8_lossy(&out);
        assert!(text.contains("FATAL") && text.contains("08P01"), "{text}");
        assert!(text.contains("malformed Bind message: invalid Bind parameter length"), "{text}");

        let mut out: Vec<u8> = Vec::new();
        let e = io::Error::new(io::ErrorKind::BrokenPipe, "gone");
        assert_eq!(malformed_message(&mut out, "Parse", e).await.kind(), io::ErrorKind::BrokenPipe);
        assert!(out.is_empty());
    }
}

/// TLS client certificates for `cert` authentication (`AuthMethod::Cert`).
pub mod client_cert {
    use std::collections::HashMap;
    use std::sync::OnceLock;

    static CA: OnceLock<String> = OnceLock::new();
    static MAP: OnceLock<HashMap<String, String>> = OnceLock::new();

    tokio::task_local! {
        static CERT: Option<Vec<u8>>;
    }

    /// `--pg-client-ca`: the CA client certificates are verified against.
    pub fn set_ca(path: String) {
        let _ = CA.set(path);
    }

    pub fn ca() -> Option<&'static str> {
        CA.get().map(String::as_str)
    }

    /// `--pg-cert-map`: lines `<sha256 fingerprint hex> <role>`.
    pub fn load_map(path: &str) -> Result<(), String> {
        let text = std::fs::read_to_string(path).map_err(|e| format!("{path}: {e}"))?;
        let mut map = HashMap::new();
        for line in text.lines().map(str::trim).filter(|l| !l.is_empty() && !l.starts_with('#')) {
            let mut w = line.split_whitespace();
            let (Some(fp), Some(role)) = (w.next(), w.next()) else {
                return Err(format!("{path}: expected `<fingerprint> <role>`: {line:?}"));
            };
            map.insert(fp.replace(':', "").to_ascii_lowercase(), role.to_string());
        }
        let _ = MAP.set(map);
        Ok(())
    }

    /// Runs `f` with the session's verified client certificate.
    pub async fn scoped<F: std::future::Future>(cert: Option<Vec<u8>>, f: F) -> F::Output {
        CERT.scope(cert, f).await
    }

    /// The session's verified client certificate (DER), if it presented one.
    pub fn current() -> Option<Vec<u8>> {
        CERT.try_with(|c| c.clone()).ok().flatten()
    }

    fn fingerprint(der: &[u8]) -> String {
        crate::core::fips::sha256(der).iter().map(|b| format!("{b:02x}")).collect()
    }

    /// The subject's common name: the last `CN` attribute in the certificate
    /// (the issuer's comes first in the TBS structure, the subject's after).
    pub fn common_name(der: &[u8]) -> Option<String> {
        const OID_CN: [u8; 5] = [0x06, 0x03, 0x55, 0x04, 0x03];
        let mut found = None;
        let mut i = 0;
        while i + OID_CN.len() + 2 <= der.len() {
            if der[i..i + OID_CN.len()] == OID_CN {
                let at = i + OID_CN.len();
                let tag = der[at];
                let len = der[at + 1] as usize;
                // UTF8String, PrintableString, IA5String; short-form lengths.
                if matches!(tag, 0x0c | 0x13 | 0x16) && len < 0x80 && at + 2 + len <= der.len() {
                    if let Ok(s) = std::str::from_utf8(&der[at + 2..at + 2 + len]) {
                        found = Some(s.to_string());
                    }
                }
                i = at;
            }
            i += 1;
        }
        found
    }

    /// Whether `der` names `role`: by the fingerprint map, else by its CN.
    pub fn names(der: &[u8], role: &str) -> bool {
        if let Some(mapped) = MAP.get().and_then(|m| m.get(&fingerprint(der))) {
            return mapped == role;
        }
        common_name(der).as_deref() == Some(role)
    }
}

#[cfg(test)]
mod mission_critical_parse_tests {
    use super::*;

    #[test]
    fn verify_calls_parse() {
        assert_eq!(parse_verify("SELECT rdb_verify_database()"), Some(Ok(None)));
        assert_eq!(parse_verify("select  RDB_VERIFY_DATABASE() ;"), Some(Ok(None)));
        assert_eq!(parse_verify("SELECT rdb_verify_table('t')"), Some(Ok(Some("t".into()))));
        assert!(matches!(parse_verify("SELECT rdb_verify_table(t)"), Some(Err(_))));
        assert_eq!(parse_verify("SELECT rdb_verify_databases()"), None);
        assert_eq!(parse_verify("SELECT 1"), None);
    }
}

#[cfg(test)]
mod foreign_key_field_tests {
    use super::foreign_key_fields;

    #[test]
    fn a_foreign_key_violation_is_split_as_postgresql_sends_it() {
        let f = foreign_key_fields(r#"insert or update on table "c" violates foreign key constraint "c_a_fk": key (a)=(20) is not present in table "p""#).unwrap();
        assert_eq!(f.message, r#"insert or update on table "c" violates foreign key constraint "c_a_fk""#);
        assert_eq!(f.detail.as_deref(), Some(r#"Key (a)=(20) is not present in table "p"."#));
        assert_eq!(f.table, "c");

        let f = foreign_key_fields(r#"update or delete on table "p" violates foreign key constraint "cd_a" on table "cd": key (a)=(10) is still referenced from table "cd""#).unwrap();
        assert_eq!(f.message, r#"update or delete on table "p" violates foreign key constraint "cd_a" on table "cd""#);
        assert_eq!(f.detail.as_deref(), Some(r#"Key (a)=(10) is still referenced from table "cd"."#));
        assert_eq!(f.table, "cd");

        let f = foreign_key_fields(r#"update or delete on table "p" violates foreign key constraint "f" on table "c""#).unwrap();
        assert_eq!(f.detail, None);
        assert_eq!(f.table, "c");

        assert!(foreign_key_fields("duplicate key value violates unique constraint \"k\"").is_none());
    }
}
