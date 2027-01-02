use cacheguard::CacheGuard;
use log::{debug, error, info, warn};
use rustls::ServerConfig;
use rustls::compress::CompressionCache;
use rustls::crypto::aws_lc_rs::Ticketer;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::ServerSessionMemoryCache;
use socket2::{Domain, Protocol, SockAddr, Socket, TcpKeepalive, Type};
use std::future::Future;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::task::JoinSet;
use tokio_rustls::TlsAcceptor;

use crate::cert::generate_self_signed_cert;
use crate::interrupt::{Guard, Interrupted, StopListener, StopSignal};
use crate::net::{Accepted, Listener, Peer, ServerStream, Version};
use crate::session::{AuthChannel, Principal, ServerAuthenticator};
use crate::tls::{ClientAuth, Fingerprint};
use crate::frame::{FrameReader, FrameWriter, KIND_DATA, KIND_FAILED, KIND_TIMED_OUT, Tag};
use crate::error::RastcpError;
use crate::{ALPN_MULTIPLEXED, ALPN_PROTOCOL};
#[cfg(unix)]
use crate::net::{PREAMBLE_LEN, SocketFile};

const DEFAULT_MAX_CONNECTIONS: usize = 512;
const HARD_MAX_CONNECTIONS: usize = 4_096;
const RESERVED_SERVER_FDS: usize = 256;
const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// How long a caller has to finish proving who it is. Short: nothing has been
/// authenticated yet, so the connection slot it holds is one an anonymous peer
/// is holding.
const DEFAULT_AUTH_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_SHUTDOWN_GRACE: Duration = Duration::from_secs(10);
/// How many requests one multiplexed connection may have being handled at
/// once. Past it the connection is not read until one finishes, so the peer
/// is slowed by TCP rather than the server by an unbounded number of tasks.
const DEFAULT_MAX_IN_FLIGHT: usize = 256;
const ACCEPT_POLL_INTERVAL: Duration = Duration::from_secs(1);
const DRAIN_POLL_INTERVAL: Duration = Duration::from_millis(50);

/// How many connections this process has descriptors for, two for each and
/// some left for the rest of it.
pub fn connections_the_files_allow() -> usize {
    #[cfg(unix)]
    {
        let mut limit = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };

        if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } == 0 {
            let soft_limit = if limit.rlim_cur == libc::RLIM_INFINITY {
                usize::MAX
            } else {
                limit.rlim_cur as usize
            };

            return soft_limit
                .saturating_sub(RESERVED_SERVER_FDS)
                .saturating_div(2)
                .max(1);
        }
    }

    DEFAULT_MAX_CONNECTIONS
}

fn runtime_connection_budget() -> usize {
    connections_the_files_allow().min(HARD_MAX_CONNECTIONS)
}

/// Who may begin a connection ([`TcpServerBuilder::admission`]).
pub trait Admission: Send + Sync {
    /// Asked at the accept, before anything is read: a place among those
    /// that have not logged in, or `None` and the connection is closed.
    fn admit(&self, peer: Peer) -> Option<Box<dyn Admitted>>;
}

/// A connection's place until its caller has authenticated: dropped then, or
/// when the connection ends before that.
pub trait Admitted: Send + Sync {
    /// Returns when the place is needed for another, which ends the
    /// connection.
    fn ended(&self) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send + '_>>;
}

fn normalize_max_connections_with_budget(
    requested_max_connections: Option<usize>,
    connection_budget: usize,
) -> usize {
    let budget = connection_budget.clamp(1, HARD_MAX_CONNECTIONS);

    requested_max_connections
        .unwrap_or(DEFAULT_MAX_CONNECTIONS)
        .max(1)
        .min(budget)
}

fn normalize_max_connections(requested_max_connections: Option<usize>) -> usize {
    normalize_max_connections_with_budget(requested_max_connections, runtime_connection_budget())
}

/// Cloneable trigger for a server's graceful shutdown.
///
/// Signalling it stops the accept loop, lets in-flight requests finish, and
/// closes idle keep-alive connections with a proper TLS `close_notify`. Without
/// it the process just dies with connections open, which leaves peers stuck in
/// `CLOSE_WAIT` and the listening port in `TIME_WAIT`.
#[derive(Clone)]
pub struct ShutdownHandle {
    signal: Arc<StopSignal>,
    accepting: Arc<StopSignal>,
    connections: Arc<CacheGuard<std::sync::atomic::AtomicUsize>>,
}

impl ShutdownHandle {
    /// Connections open now, those still in their handshake too.
    pub fn active_connections(&self) -> usize {
        self.connections.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Stops accepting and leaves every connection as it is: the first half
    /// of [`Self::shutdown`], for a caller that ends the connections itself
    /// ([`ConnectionCloser`]). Connections arriving afterwards wait in the
    /// socket's queue. The `run*` call returns when the last connection has
    /// ended, or as after a shutdown once that is asked for too.
    pub fn stop_accepting(&self) {
        self.accepting.stop();
    }

    /// Asks the server to stop. Idempotent, and safe to call from a signal
    /// handler task while the server is still accepting. It sticks: an accept
    /// loop that starts afterwards stops at once.
    pub fn shutdown(&self) {
        self.signal.stop();
    }

    pub fn is_shutting_down(&self) -> bool {
        self.signal.is_stopping()
    }
}

/// What one turn of an accept loop produced.
enum AcceptStep {
    Connection(Accepted, Peer),
    Retry,
    Shutdown,
}

pub struct TcpServerBuilder {
    addr: String,
    port: u16,
    custom_certs: Option<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)>,
    /// A certificate replaced while the server runs (`with_reloading_cert`):
    /// it wins over `custom_certs`.
    reloading: Option<Arc<crate::tls::ReloadingCert>>,
    max_connections: Option<usize>,
    connection_backoff_ms: Option<u64>,
    session_cache_size: usize,
    handshake_timeout: Duration,
    request_timeout: Duration,
    /// `None`: the request timeout. See [`TcpServerBuilder::handler_timeout`].
    handler_timeout: Option<Option<Duration>>,
    /// See [`TcpServerBuilder::keep_idle_connections`].
    keep_idle: Option<Duration>,
    max_message_size: usize,
    max_in_flight: usize,
    inline_handlers: bool,
    drive_alone: bool,
    shutdown_grace: Duration,
    client_auth: ClientAuth,
    authenticator: Option<Arc<dyn ServerAuthenticator>>,
    auth_timeout: Duration,
    allow_tls12: bool,
    early_data: bool,
    /// A socket the caller already bound, served instead of binding
    /// `addr:port`. See [`TcpServerBuilder::with_listener`].
    listener: Option<std::net::TcpListener>,
    reuse_port: bool,
    admission: Option<Arc<dyn Admission>>,
    /// Listen on this unix socket instead of a TCP address. See
    /// [`TcpServerBuilder::unix`].
    unix_path: Option<PathBuf>,
    unix_mode: u32,
    unix_group: Option<u32>,
}

/// Who may connect to a unix socket unless a server is told otherwise: its
/// owner, and nobody else.
pub const DEFAULT_UNIX_MODE: u32 = 0o600;

pub struct TcpServer {
    listener: Listener,
    /// The TLS a TCP connection is opened with. `None` for a unix socket,
    /// which carries none.
    acceptor: Option<TlsAcceptor>,
    max_connections: usize,
    /// Padded inside the `Arc`, not outside it. An `Arc<AtomicUsize>` lays the
    /// counter out directly after the strong and weak reference counts, and this
    /// handle is cloned once per accepted connection — so the clone's refcount
    /// increment and the connection count's own increment were writes to the
    /// same cache line, from the accept loop and from every connection task
    /// that finishes. The guard moves the payload off the refcounts' line.
    current_connections: Arc<CacheGuard<std::sync::atomic::AtomicUsize>>,
    connection_backoff_ms: u64,
    handshake_timeout: Duration,
    request_timeout: Duration,
    /// How long a handler may run before the server stops waiting for it;
    /// `None` waits as long as it takes.
    handler_timeout: Option<Duration>,
    keep_idle: Option<Duration>,
    max_message_size: usize,
    max_in_flight: usize,
    inline_handlers: bool,
    drive_alone: bool,
    shutdown_grace: Duration,
    auth_timeout: Duration,
    authenticator: Option<Arc<dyn ServerAuthenticator>>,
    admission: Option<Arc<dyn Admission>>,
    stop: Arc<StopSignal>,
    /// Stops the accept loop alone ([`ShutdownHandle::stop_accepting`]).
    accepting: Arc<StopSignal>,
    /// SHA-256 of the certificate this server presents, so an operator can pin
    /// it on the other nodes without going and finding the file. `None` for a
    /// unix socket, which presents none.
    certificate_fingerprint: Option<Fingerprint>,
}

impl TcpServerBuilder {
    pub fn new(addr: &str, port: u16) -> Self {
        Self {
            addr: addr.to_string(),
            port,
            custom_certs: None,
            reloading: None,
            max_connections: None,
            connection_backoff_ms: Some(100), // Default backoff of 100ms
            session_cache_size: 1024,         // Increased from 128
            handshake_timeout: Duration::from_secs(10),
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            handler_timeout: None,
            keep_idle: None,
            max_message_size: crate::common::DEFAULT_MAX_MESSAGE_SIZE,
            max_in_flight: DEFAULT_MAX_IN_FLIGHT,
            inline_handlers: false,
            drive_alone: true,
            shutdown_grace: DEFAULT_SHUTDOWN_GRACE,
            client_auth: ClientAuth::None,
            authenticator: None,
            auth_timeout: DEFAULT_AUTH_TIMEOUT,
            // TLS 1.2 is off. Every peer that speaks this protocol is built
            // from this crate, so there is no legacy client to accommodate,
            // and 1.3 removes the whole family of downgrade, renegotiation and
            // weak-cipher problems 1.2 configurations have to be audited for.
            allow_tls12: false,
            // 0-RTT is off: early data is replayable by anyone who captured it,
            // and a replayed request on a database protocol is a repeated
            // write, not a repeated page view.
            early_data: false,
            listener: None,
            reuse_port: false,
            admission: None,
            unix_path: None,
            unix_mode: DEFAULT_UNIX_MODE,
            unix_group: None,
        }
    }

    /// A builder for a server on the unix socket at `path`.
    ///
    /// Connections carry no TLS: see [`crate::net`] for why that is the right
    /// choice on one machine. Who may connect is decided by the socket file's
    /// permissions ([`TcpServerBuilder::unix_mode`], owner only by default),
    /// and an authenticator, if one is set, runs as it does on TCP — with the
    /// caller's user and process, as the kernel reports them, available to it
    /// in [`crate::session::AuthChannel::peer`].
    ///
    /// A socket file left behind by a server that stopped without cleaning up
    /// is replaced; one that a server is listening on, or a path that is not a
    /// socket, is refused. The file is removed when the server is dropped.
    ///
    /// The options that only mean something with TLS — certificates, TLS 1.2,
    /// early data, sharing a port — have no effect. A client certificate
    /// requirement is refused rather than ignored, because ignoring it would
    /// serve callers it was meant to keep out.
    #[cfg(unix)]
    pub fn unix(path: impl Into<PathBuf>) -> Self {
        let path = path.into();
        let mut builder = Self::new("127.0.0.1", 0);
        builder.addr = format!("unix:{}", path.display());
        builder.unix_path = Some(path);
        builder
    }

    /// The permissions of the socket file of a [`TcpServerBuilder::unix`]
    /// server, as a mode such as `0o660`. Connecting needs write permission.
    /// Default `0o600`: the owner only.
    pub fn unix_mode(mut self, mode: u32) -> Self {
        self.unix_mode = mode;
        self
    }

    /// The group that owns the socket file of a [`TcpServerBuilder::unix`]
    /// server, by id ([`crate::net::group_id`] looks one up by name). With a
    /// mode such as `0o660`, it is the group whose members may connect. The
    /// server's user has to be a member of it.
    pub fn unix_group(mut self, group: u32) -> Self {
        self.unix_group = Some(group);
        self
    }

    /// A builder that serves `listener` rather than binding an address itself.
    ///
    /// For callers that must know the port before the server exists — tests
    /// above all, which bind `127.0.0.1:0` and hand the socket over. Taking a
    /// port *number* instead means letting go of the socket first, and in the
    /// window between that and the server's own bind another test can be
    /// handed the same freed port: one of them then fails to bind, or, worse,
    /// a client reaches the other test's server. Holding the socket throughout
    /// closes the window.
    ///
    /// The listener's own address is what is served; `addr` and `port` are
    /// taken from it for logging. Keepalive is applied to it as it is to a
    /// socket this builder binds.
    pub fn from_listener(listener: std::net::TcpListener) -> std::io::Result<Self> {
        let local = listener.local_addr()?;
        Ok(Self::new(&local.ip().to_string(), local.port()).with_listener(listener))
    }

    /// Serves `listener` instead of binding `addr:port`. See
    /// [`TcpServerBuilder::from_listener`].
    pub fn with_listener(mut self, listener: std::net::TcpListener) -> Self {
        self.listener = Some(listener);
        self
    }

    /// The credential exchange every caller must complete before its first
    /// request is served.
    ///
    /// Orthogonal to [`TcpServerBuilder::client_auth`], which asks a different
    /// question — is this machine part of the cluster — and is answered inside
    /// the TLS handshake. A deployment can sensibly use both, one, or (on a
    /// loopback listener) neither.
    pub fn authenticator(mut self, authenticator: Arc<dyn ServerAuthenticator>) -> Self {
        self.authenticator = Some(authenticator);
        self
    }

    /// How long a caller has to finish authenticating. Default 10s.
    pub fn auth_timeout(mut self, timeout: Duration) -> Self {
        self.auth_timeout = timeout;
        self
    }

    /// Also accept TLS 1.2, for a peer that cannot speak 1.3.
    ///
    /// Off by default, and worth leaving off: 1.2 brings back negotiable key
    /// exchange and cipher suites, and with them the downgrade dances 1.3
    /// removed. Turning it on also silently disables channel binding — the
    /// exporter this crate binds an authentication exchange to is a 1.3
    /// construct — so an authenticated server refuses to build with it on.
    pub fn allow_tls12(mut self, allow: bool) -> Self {
        self.allow_tls12 = allow;
        self
    }

    /// Accept TLS 1.3 early data (0-RTT).
    ///
    /// Off by default. Early data is replayable: an attacker who captured a
    /// 0-RTT request can send it again, and the server has no way to tell the
    /// copy from the original. That is tolerable for an idempotent GET and not
    /// for `INSERT`. Turn it on only for a workload where every request that
    /// could arrive first is idempotent.
    pub fn early_data(mut self, enabled: bool) -> Self {
        self.early_data = enabled;
        self
    }

    /// Whether callers must present a certificate, and which are acceptable.
    ///
    /// Anything other than [`ClientAuth::None`] makes the handshake itself the
    /// authorisation check: a caller without an acceptable certificate never
    /// reaches the request handler.
    pub fn client_auth(mut self, client_auth: ClientAuth) -> Self {
        self.client_auth = client_auth;
        self
    }

    pub fn with_certificates(
        mut self,
        certs: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
    ) -> Self {
        self.custom_certs = Some((certs, key));
        self
    }

    /// Takes the certificate from `cert` at each handshake, so a renewed
    /// one is served without a restart (see [`crate::tls::ReloadingCert`]).
    pub fn with_reloading_cert(mut self, cert: Arc<crate::tls::ReloadingCert>) -> Self {
        self.reloading = Some(cert);
        self
    }

    pub fn max_connections(mut self, max: usize) -> Self {
        self.max_connections = Some(max);
        self
    }

    /// Asks `admission` for each connection until its caller has
    /// authenticated. It bounds them, so [`Self::max_connections`] is held to
    /// what the process's descriptors allow and to no other number.
    pub fn admission(mut self, admission: Arc<dyn Admission>) -> Self {
        self.admission = Some(admission);
        self
    }

    pub fn connection_backoff_ms(mut self, ms: u64) -> Self {
        self.connection_backoff_ms = Some(ms);
        self
    }

    pub fn session_cache_size(mut self, size: usize) -> Self {
        self.session_cache_size = size;
        self
    }

    pub fn handshake_timeout(mut self, timeout: Duration) -> Self {
        self.handshake_timeout = timeout;
        self
    }

    /// How long a connection may sit idle before it is closed, and, unless
    /// [`TcpServerBuilder::handler_timeout`] says otherwise, how long a
    /// handler may run. Default 30 s.
    pub fn request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = timeout;
        self
    }

    /// How long one handler may run before the server stops waiting for it.
    /// Unset, it is the request timeout; `None` waits for every handler
    /// however long it runs.
    ///
    /// What happens at the limit depends on the protocol. A multiplexed
    /// (`rastcp/2`) request is answered as timed out and its handler is
    /// dropped; the connection goes on. A plain (`rastcp/1`) frame has no
    /// tag to say "timed out" with, so the handler is dropped and the
    /// connection closed: whatever the connection held (a transaction, a
    /// session) goes with it.
    ///
    /// A handler that bounds itself (a database that stops a statement at
    /// its own deadline and answers with an error) wants `None`: its answer
    /// is then always the one the caller gets, and its connection outlives a
    /// slow statement. Dropping a handler where it waits also skips whatever
    /// it would have put back on the way out. The idle limit stays the
    /// request timeout either way.
    pub fn handler_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.handler_timeout = Some(timeout);
        self
    }

    /// Keeps a multiplexed (`rastcp/2`) connection open however long nothing
    /// is asked on it, for a server whose connections hold what an idle
    /// caller comes back to (an open transaction). A peer that is gone is
    /// found by the kernel instead, which asks after it when the connection
    /// has been quiet for `probe` and ends it when nothing answers.
    ///
    /// Only for peers known by their certificate: anyone else could hold
    /// connections for nothing. The request timeout still bounds how long a
    /// reply may take to be read.
    pub fn keep_idle_connections(mut self, probe: Duration) -> Self {
        self.keep_idle = Some(probe);
        self
    }

    /// The largest request this server reads, in bytes. A longer one ends the
    /// connection before any of it is buffered. The default is
    /// [`crate::common::DEFAULT_MAX_MESSAGE_SIZE`].
    pub fn max_message_size(mut self, bytes: usize) -> Self {
        self.max_message_size = bytes;
        self
    }

    /// Lets several servers listen on this address at once (`SO_REUSEPORT`).
    ///
    /// The kernel then deals incoming connections between them. That is how a
    /// process runs one server per core, each on a thread and a
    /// single-threaded runtime of its own, so that a connection never leaves
    /// the core that accepted it; measured on an echo handler that saves 4–11%
    /// of the server's cycles per request against one server on a
    /// work-stealing runtime. Every server sharing the address has to set
    /// this, and it has no effect on a listener passed in already bound.
    ///
    /// Off by default: with it on, a second process started by mistake binds
    /// the same port without complaint and takes a share of the connections.
    pub fn reuse_port(mut self, reuse: bool) -> Self {
        self.reuse_port = reuse;
        self
    }

    /// How many requests a multiplexed connection may have being handled at
    /// once. Default 256.
    ///
    /// A connection at the limit is not read until a request finishes, so a
    /// peer that sends faster than its requests are served is held back by
    /// TCP. A plain (`rastcp/1`) connection handles one request at a time
    /// whatever this is.
    pub fn max_in_flight(mut self, requests: usize) -> Self {
        self.max_in_flight = requests.max(1);
        self
    }

    /// Whether a multiplexed connection starts each handler on its own task
    /// before handing it to the runtime. Off by default.
    ///
    /// Off, every request of a multiplexed connection is given to the runtime
    /// as it arrives, so its requests run on every core at once. That is what
    /// a handler that does real work needs: the connection only moves bytes.
    ///
    /// On, the connection polls each handler once itself, and only one that
    /// has to wait is given to the runtime. A handler that answers without
    /// waiting then costs no task and no allocation — worth having when
    /// handlers are that cheap, as a cache lookup is: an echo is served at a
    /// third of the cost. It is the wrong choice for anything that computes
    /// before it first waits, because that computing is then done by the
    /// connection, one request after another, while the rest of the machine
    /// idles. Measured with the database's point query, 16 callers on one
    /// connection ran at a third of the rate with this on.
    ///
    /// A plain (`rastcp/1`) connection runs its handlers itself whatever
    /// this is: its requests are answered in order, one at a time.
    pub fn inline_handlers(mut self, inline: bool) -> Self {
        self.inline_handlers = inline;
        self
    }

    /// Whether a multiplexed connection runs a request itself while it is
    /// the only one the connection has. On by default.
    ///
    /// A request that arrives when nothing else is in flight and nothing is
    /// queued behind it is driven by the connection's own task, across its
    /// waits, while the connection goes on reading. The moment another frame
    /// arrives, that request is handed to the runtime like any other, and
    /// the new one is too: requests that overlap run on every core at once,
    /// as with this off. What it saves is the task each request otherwise
    /// costs (a spawn, a join, a wake-up of another worker): about a sixth of
    /// a point query on the database, for every client that sends one
    /// request at a time on a connection, which is how a pool of connections
    /// is used.
    ///
    /// The cost is bounded by one stretch of computing: a frame that arrives
    /// while the connection's request is computing between two waits is read
    /// when that stretch ends. A request driven this way keeps the handler
    /// timeout, and one that panics is answered as failed, as a task's is.
    /// Ignored with [`Self::inline_handlers`], which polls every handler
    /// first.
    pub fn drive_alone(mut self, drive: bool) -> Self {
        self.drive_alone = drive;
        self
    }

    /// How long a shutdown waits for in-flight connections before closing them
    /// anyway. Past this point a stuck handler would keep the process alive.
    pub fn shutdown_grace(mut self, grace: Duration) -> Self {
        self.shutdown_grace = grace;
        self
    }

    pub async fn build(self) -> Result<TcpServer, RastcpError> {
        self.build_sync()
    }

    /// Builds and binds without being a future.
    ///
    /// Nothing in the build actually awaits — it loads certificates, makes a
    /// socket and binds it — and a caller that is not itself a future needs to
    /// learn whether the bind succeeded. Returning a future only lets that
    /// failure surface later, inside a spawned task, where the operator who
    /// asked for the listener cannot be told about it.
    ///
    /// Must be called from within a Tokio runtime: registering the listener
    /// with the reactor needs one.
    pub fn build_sync(self) -> Result<TcpServer, RastcpError> {
        crate::tls::install_default_provider();
        
        let max_connections = match self.admission {
            Some(_) => self.max_connections.unwrap_or(DEFAULT_MAX_CONNECTIONS).clamp(1, connections_the_files_allow()),
            None => normalize_max_connections(self.max_connections),
        };

        if let Some(requested_max_connections) = self.max_connections {
            if max_connections < requested_max_connections {
                warn!(
                    "Clamping requested max_connections from {} to {} to stay within the process fd budget",
                    requested_max_connections,
                    max_connections
                );
            }
        }

        #[cfg(unix)]
        if let Some(path) = self.unix_path.as_ref() {
            if self.client_auth.authenticates() {
                return Err(RastcpError::SocketBindingError(
                    "a unix socket carries no TLS, so it cannot ask its callers for a \
                     certificate; who may connect to one is decided by its file's permissions"
                        .to_string(),
                ));
            }
            if self.listener.is_some() {
                return Err(RastcpError::SocketBindingError(
                    "a server cannot be given a TCP listener and a unix socket path at once"
                        .to_string(),
                ));
            }

            let (listener, file) = SocketFile::bind(path, self.unix_mode, self.unix_group)?;
            let listener = tokio::net::UnixListener::from_std(listener)
                .map_err(|e| RastcpError::SocketBindingError(e.to_string()))?;

            info!("Server built to listen on {}", self.addr);

            return Ok(TcpServer {
                listener: Listener::Unix { listener, file },
                acceptor: None,
                max_connections,
                current_connections: Arc::new(CacheGuard::new(
                    std::sync::atomic::AtomicUsize::new(0),
                )),
                connection_backoff_ms: self.connection_backoff_ms.unwrap_or(100),
                handshake_timeout: self.handshake_timeout,
                request_timeout: self.request_timeout,
                handler_timeout: self.handler_timeout.unwrap_or(Some(self.request_timeout)),
                keep_idle: self.keep_idle,
                max_message_size: self.max_message_size,
                max_in_flight: self.max_in_flight,
                inline_handlers: self.inline_handlers,
                drive_alone: self.drive_alone,
                shutdown_grace: self.shutdown_grace,
                auth_timeout: self.auth_timeout,
                authenticator: self.authenticator,
                admission: self.admission,
                stop: StopSignal::new(),
            accepting: StopSignal::new(),
                certificate_fingerprint: None,
            });
        }

        // Load TLS certificates
        // A reloading certificate is the server's own; nothing is generated.
        let (certs, private_key) = match (&self.reloading, self.custom_certs) {
            (Some(_), _) => (Vec::new(), None),
            (None, Some((certs, key))) => (certs, Some(key)),
            (None, None) => {
                let (certs, key) = generate_self_signed_cert()
                    .map_err(|e| RastcpError::CertificateLoading(e.to_string()))?;
                (certs, Some(key))
            }
        };

        let certificate_fingerprint = match &self.reloading {
            Some(r) => Some(r.leaf_fingerprint()),
            None => certs.first().map(crate::tls::fingerprint),
        };

        if self.allow_tls12 && self.authenticator.is_some() {
            return Err(RastcpError::AuthenticationError(
                "an authenticated server cannot allow TLS 1.2: the channel binding that keeps \
                 the credential exchange from being relayed is a TLS 1.3 exporter"
                    .to_string(),
            ));
        }

        // Create TLS config. TLS 1.3 only unless an operator asked otherwise:
        // see `TcpServerBuilder::allow_tls12`.
        let versions: &[&'static rustls::SupportedProtocolVersion] = if self.allow_tls12 {
            &[&rustls::version::TLS13, &rustls::version::TLS12]
        } else {
            &[&rustls::version::TLS13]
        };
        let builder = ServerConfig::builder_with_protocol_versions(versions);

        let wants_cert = match crate::tls::client_verifier(&self.client_auth)? {
            Some(verifier) => builder.with_client_cert_verifier(verifier),
            None => builder.with_no_client_auth(),
        };
        let mut server_config = match &self.reloading {
            Some(reloading) => wants_cert.with_cert_resolver(reloading.clone()),
            None => wants_cert
                .with_single_cert(certs, private_key.expect("a key goes with every certificate but a reloading one"))
                .map_err(|e| RastcpError::CertificateLoading(e.to_string()))?,
        };

        // 0 disables 0-RTT entirely; see `TcpServerBuilder::early_data`.
        server_config.max_early_data_size = if self.early_data { 1024 } else { 0 };
        server_config.ticketer = Ticketer::new().unwrap();
        server_config.session_storage = ServerSessionMemoryCache::new(self.session_cache_size);
        // A protocol identifier of our own, rather than claiming to be HTTP.
        // Naming the protocol is what stops a client of *this* server being
        // steered into handing its bytes to some other TLS service that happens
        // to share the certificate, and vice versa.
        // Both versions are offered; a client asks for the one it speaks.
        server_config.alpn_protocols = vec![ALPN_MULTIPLEXED.to_vec(), ALPN_PROTOCOL.to_vec()];
        server_config.cert_compression_cache = Arc::new(CompressionCache::new(64));
        // Half-RTT data goes out before the client's Finished — and so before a
        // client certificate has been verified. Harmless when nobody is being
        // asked to prove anything; a disclosure to an unverified peer when they
        // are.
        server_config.send_half_rtt_data =
            !self.client_auth.authenticates() && self.authenticator.is_none();
        server_config.send_tls13_tickets = 2;

        let listener = match self.listener {
            Some(listener) => Self::adopt(listener)?,
            None => Self::bind_socket(&self.addr, self.port, self.reuse_port)?,
        };
        let tokio_listener = TcpListener::from_std(listener)
            .map_err(|e| RastcpError::SocketBindingError(e.to_string()))?;

        let acceptor = TlsAcceptor::from(Arc::new(server_config));

        info!("Server built to listen on {}:{}", self.addr, self.port);

        Ok(TcpServer {
            listener: Listener::Tcp(tokio_listener),
            acceptor: Some(acceptor),
            max_connections,
            current_connections: Arc::new(CacheGuard::new(std::sync::atomic::AtomicUsize::new(0))),
            connection_backoff_ms: self.connection_backoff_ms.unwrap_or(100),
            handshake_timeout: self.handshake_timeout,
            request_timeout: self.request_timeout,
            handler_timeout: self.handler_timeout.unwrap_or(Some(self.request_timeout)),
            keep_idle: self.keep_idle,
            max_message_size: self.max_message_size,
            max_in_flight: self.max_in_flight,
            inline_handlers: self.inline_handlers,
            drive_alone: self.drive_alone,
            shutdown_grace: self.shutdown_grace,
            auth_timeout: self.auth_timeout,
            authenticator: self.authenticator,
            admission: self.admission,
            stop: StopSignal::new(),
            accepting: StopSignal::new(),
            certificate_fingerprint,
        })
    }

    /// Readies a socket the caller bound for the accept loop: non-blocking, as
    /// the reactor needs, and with the keepalive a socket bound here gets.
    fn adopt(listener: std::net::TcpListener) -> Result<std::net::TcpListener, RastcpError> {
        listener
            .set_nonblocking(true)
            .map_err(|e| RastcpError::SocketBindingError(e.to_string()))?;
        let socket = socket2::SockRef::from(&listener);
        _ = socket.set_tcp_nodelay(true);
        socket
            .set_tcp_keepalive(&TcpKeepalive::new().with_time(Duration::from_secs(7200)))
            .map_err(|e| RastcpError::SocketKeepAliveError(e.to_string()))?;
        Ok(listener)
    }

    /// Binds and listens on `addr:port`.
    fn bind_socket(
        addr: &str,
        port: u16,
        reuse_port: bool,
    ) -> Result<std::net::TcpListener, RastcpError> {
        let ip_addr = IpAddr::from_str(addr).map_err(|_| {
            RastcpError::SocketBindingError(format!("{:?} is not an IP address to bind", addr))
        })?;

        let addr = SocketAddr::from((ip_addr, port));

        // The socket the process before this one left for it.
        #[cfg(unix)]
        if let Some(listener) = crate::handover::take_tcp(addr) {
            return Self::adopt(listener);
        }

        // The address's own family: an IPv6 address (a shard's public one,
        // which gateways dial to save an IPv4 address) needs an IPv6 socket.
        let socket = Socket::new_raw(Domain::for_address(addr), Type::STREAM, Some(Protocol::TCP))
            .map_err(|e| RastcpError::SocketBindingError(e.to_string()))?;

        // `new_raw` leaves out close-on-exec: without it the listener
        // outlives an `exec` of the process (a Raft replica restarting in
        // place to install a snapshot), and the new image cannot bind.
        #[cfg(unix)]
        socket
            .set_cloexec(true)
            .map_err(|e| RastcpError::SocketBindingError(e.to_string()))?;
        _ = socket.set_tcp_nodelay(true);
        _ = socket.set_nonblocking(true);
        // SO_REUSEADDR lets the listener rebind while sockets from a previous
        // instance are still draining in TIME_WAIT. Without it, restarting right
        // after a Ctrl+C fails with EADDRINUSE until the kernel expires those
        // sockets (up to 60s). It does not allow a second live listener on the
        // same address - that would need SO_REUSEPORT.
        socket
            .set_reuse_address(true)
            .map_err(|e| RastcpError::SocketBindingError(e.to_string()))?;
        if reuse_port {
            #[cfg(unix)]
            socket
                .set_reuse_port(true)
                .map_err(|e| RastcpError::SocketBindingError(e.to_string()))?;

            #[cfg(not(unix))]
            return Err(RastcpError::SocketBindingError(
                "sharing a port between listeners is not supported on this platform".to_string(),
            ));
        }
        // Not `_ =`: a bind that failed has to reach the caller, or the server
        // reports itself started while holding no port.
        if let Err(e) = socket.bind(&SockAddr::from(addr)) {
            // Held by a socket left for this process on another address of
            // the port: that one is not wanted, then.
            #[cfg(unix)]
            if e.kind() == std::io::ErrorKind::AddrInUse && crate::handover::give_up_port(port) {
                return Self::bind_socket(&ip_addr.to_string(), port, reuse_port);
            }
            return Err(RastcpError::SocketBindingError(format!("{}: {}", addr, e)));
        }
        socket
            .listen(i32::MAX)
            .map_err(|e| RastcpError::SocketListeningError(e.to_string()))?;
        let tcp_keep_alive = &TcpKeepalive::new().with_time(Duration::from_secs(7200));
        _ = socket
            .set_tcp_keepalive(tcp_keep_alive)
            .map_err(|e| RastcpError::SocketKeepAliveError(e.to_string()))?;

        Ok(socket.into())
    }
}

impl TcpServer {
    pub async fn new(addr: &str, port: u16) -> Result<Self, RastcpError> {
        TcpServerBuilder::new(addr, port).build().await
    }

    /// SHA-256 of the certificate this server presents.
    ///
    /// What the other nodes pin. Printed at start-up so setting a cluster up
    /// does not need a detour through `openssl`. `None` for a server on a unix
    /// socket, which presents no certificate.
    /// How long a connection may sit idle before it is closed
    /// ([`TcpServerBuilder::request_timeout`]).
    pub fn request_timeout(&self) -> Duration {
        self.request_timeout
    }

    /// How long a handler may run before the server stops waiting for it
    /// ([`TcpServerBuilder::handler_timeout`]); `None` is no limit.
    pub fn handler_timeout(&self) -> Option<Duration> {
        self.handler_timeout
    }

    pub fn certificate_fingerprint(&self) -> Option<Fingerprint> {
        self.certificate_fingerprint
    }

    /// What this server listens on: `host:port`, or `unix:<path>`.
    pub fn local_endpoint(&self) -> String {
        self.listener.describe()
    }

    /// Hands out a trigger for a graceful shutdown of this server.
    pub fn shutdown_handle(&self) -> ShutdownHandle {
        ShutdownHandle {
            signal: self.stop.clone(),
            accepting: self.accepting.clone(),
            connections: self.current_connections.clone(),
        }
    }

    /// Asks this server to stop accepting and drain. See [`ShutdownHandle`].
    pub fn shutdown(&self) {
        self.shutdown_handle().shutdown();
    }

    pub fn is_shutting_down(&self) -> bool {
        self.stop.is_stopping()
    }

    /// The most connections it has open at once: what it was asked for,
    /// within what the process's descriptors allow.
    pub fn max_connections(&self) -> usize {
        self.max_connections
    }

    pub fn active_connections(&self) -> usize {
        self.current_connections
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// One turn of an accept loop: a connection, a retry, or a shutdown.
    ///
    /// The accept still carries its own timeout so a loop that is not watching
    /// anything else cannot park forever, and the shutdown branch is `biased`
    /// so a pending stop wins over a connection that arrives in the same tick.
    async fn next_connection(&self, shutdown: &mut StopListener, accepting: &mut StopListener) -> AcceptStep {
        tokio::select! {
            biased;

            _ = shutdown.stopped() => AcceptStep::Shutdown,
            _ = accepting.stopped() => AcceptStep::Shutdown,

            accepted = tokio::time::timeout(ACCEPT_POLL_INTERVAL, self.listener.accept()) => {
                match accepted {
                    Ok(Ok((stream, peer))) => AcceptStep::Connection(stream, peer),
                    Ok(Err(e)) => {
                        error!("Failed to accept connection: {}", e);
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        AcceptStep::Retry
                    }
                    // Timeout on accept - just continue
                    Err(_) => AcceptStep::Retry,
                }
            }
        }
    }

    /// Sleeps out a capacity backoff, cutting it short if a shutdown lands.
    /// Returns false when the caller should stop accepting.
    async fn sleep_or_shutdown(
        &self,
        duration: Duration,
        shutdown: &mut StopListener,
    ) -> bool {
        tokio::select! {
            biased;

            _ = shutdown.stopped() => false,
            _ = tokio::time::sleep(duration) => true,
        }
    }

    /// Waits for the connections still being served to finish once the accept
    /// loop has stopped. Handlers close their own sockets when they see the
    /// shutdown, so this is only bounded waiting, and the grace period keeps a
    /// single wedged handler from holding the process open forever.
    async fn drain_connections(&self) {
        let active = self.active_connections();

        if active == 0 {
            info!("Accept loop stopped, no active connections; shutdown complete");
            return;
        }

        info!(
            "Accept loop stopped, draining {} active connection(s) (grace {:?})",
            active, self.shutdown_grace
        );

        let deadline = tokio::time::Instant::now() + self.shutdown_grace;

        loop {
            let active = self.active_connections();

            if active == 0 {
                info!("All connections drained; shutdown complete");
                return;
            }

            if tokio::time::Instant::now() >= deadline {
                warn!(
                    "Shutdown grace period elapsed with {} connection(s) still active; closing anyway",
                    active
                );
                return;
            }

            debug!("Waiting for {} active connection(s) to finish", active);
            tokio::time::sleep(DRAIN_POLL_INTERVAL).await;
        }
    }

    /// The accept loop every `run*` method shares.
    ///
    /// One loop rather than one per handler shape: the capacity backoff, the
    /// shutdown handling and — since authentication was added — the check that
    /// a caller proved who it is all live here, so a new `run*` variant cannot
    /// quietly be written without them.
    async fn accept_loop<S, Fut>(&self, serve: S) -> Result<(), RastcpError>
    where
        S: Fn(Accepted, Peer, StopListener) -> Fut + Send + Sync,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let mut shutdown = self.stop.listen();
        let mut accepting = self.accepting.listen();
        let mut consecutive_max_connections = 0;

        loop {
            if self.is_shutting_down() || self.accepting.is_stopping() {
                break;
            }

            let current = self
                .current_connections
                .load(std::sync::atomic::Ordering::Relaxed);
            if current >= self.max_connections {
                consecutive_max_connections += 1;

                // Exponential backoff if consistently at capacity
                let backoff = std::cmp::min(
                    self.connection_backoff_ms * consecutive_max_connections,
                    1000, // Max 1 second backoff
                );

                warn!(
                    "At connection capacity ({}/{}), backing off for {}ms",
                    current, self.max_connections, backoff
                );

                if !self
                    .sleep_or_shutdown(Duration::from_millis(backoff), &mut shutdown)
                    .await
                {
                    break;
                }

                continue;
            } else {
                consecutive_max_connections = 0;
            }

            let (stream, addr) = match self.next_connection(&mut shutdown, &mut accepting).await {
                AcceptStep::Connection(stream, peer) => (stream, peer),
                AcceptStep::Retry => continue,
                AcceptStep::Shutdown => break,
            };

            info!("New connection from {}", addr);

            let conn_counter = self.current_connections.clone();
            // Each connection watches the same signal, so a shutdown also ends
            // idle keep-alive sessions instead of waiting out the grace period.
            let connection_shutdown = self.stop.listen();

            // Increment connection counter
            let current = conn_counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            debug!("Active connections: {}", current + 1);

            let connection = serve(stream, addr, connection_shutdown);

            // Given back when the task ends, however it ends. A handler that
            // panics unwinds this task, and a count decremented only on the
            // way out of an orderly return would then include that connection
            // for ever: enough panics and the server is at capacity with
            // nobody connected.
            let open = OpenConnection(conn_counter);

            tokio::spawn(async move {
                let _open = open;
                connection.await;
            });
        }

        while !self.is_shutting_down() && self.active_connections() > 0 {
            self.sleep_or_shutdown(DRAIN_POLL_INTERVAL, &mut shutdown).await;
        }
        self.drain_connections().await;

        Ok(())
    }

    /// Serves with a handler made for each connection once its caller has
    /// authenticated: `open` is given the principal and what the connection
    /// is, and returns what serves that connection's requests.
    ///
    /// Every `run*` method is this one, so there is exactly one path from an
    /// accepted socket to a served request.
    async fn serve_connections<M, H, Fut, R>(&self, open: M) -> Result<(), RastcpError>
    where
        M: Fn(Arc<Principal>, &ConnectionInfo, &ConnectionCloser) -> H + Send + Sync + Clone + 'static,
        H: Fn(Vec<u8>) -> Fut + Send + Sync + Clone + 'static,
        Fut: Future<Output = R> + Send + 'static,
        R: AsRef<[u8]> + Send + Sync + 'static,
    {
        let acceptor = self.acceptor.clone();
        let handshake_timeout = self.handshake_timeout;
        let auth_timeout = self.auth_timeout;
        let request_timeout = self.request_timeout;
        let handler_timeout = self.handler_timeout;
        let keep_idle = self.keep_idle;
        let max_message_size = self.max_message_size;
        let max_in_flight = self.max_in_flight;
        let inline_handlers = self.inline_handlers;
        let drive_alone = self.drive_alone;
        let authenticator = self.authenticator.clone();
        let admission = self.admission.clone();

        self.accept_loop(move |stream, peer, connection_shutdown| {
            let acceptor = acceptor.clone();
            let open = open.clone();
            let authenticator = authenticator.clone();
            // `None` inside where nobody is asked.
            let place = match &admission {
                Some(admission) => admission.admit(peer).map(Some),
                None => Some(None),
            };

            async move {
                let Some(place) = place else {
                    debug!("No place for a connection from {}", peer);
                    return;
                };
                if let Err(e) = Self::serve_connection(
                    stream,
                    peer,
                    acceptor,
                    handshake_timeout,
                    auth_timeout,
                    request_timeout,
                    handler_timeout,
                    keep_idle,
                    max_message_size,
                    max_in_flight,
                    inline_handlers,
                    drive_alone,
                    authenticator,
                    place,
                    connection_shutdown,
                    open,
                )
                .await
                {
                    error!("Connection error: {}", e);
                }
            }
        })
        .await
    }

    /// Serves with a handler that is given the authenticated caller.
    async fn serve_all<H, Fut>(&self, handler: H) -> Result<(), RastcpError>
    where
        H: Fn(Arc<Principal>, Vec<u8>) -> Fut + Send + Sync + Clone + 'static,
        Fut: Future<Output = Vec<u8>> + Send + 'static,
    {
        self.serve_connections(move |principal, _connection, _closer| {
            let handler = handler.clone();
            move |data| handler(principal.clone(), data)
        })
        .await
    }

    /// Accepts until the server is asked to shut down, then drains.
    pub async fn run<F, Fut>(&self, handler: F) -> Result<(), RastcpError>
    where
        F: Fn(Vec<u8>) -> Fut + Send + Sync + Clone + 'static,
        Fut: Future<Output = Vec<u8>> + Send + 'static,
    {
        self.serve_all(move |_principal, data| handler(data)).await
    }

    /// As [`TcpServer::run`], with the caller's identity passed to the handler.
    ///
    /// Without an authenticator configured every request arrives as
    /// [`Principal::anonymous`], which is not a superuser — so a handler that
    /// gates privileged work on the principal refuses it rather than allowing
    /// it when authentication is switched off.
    pub async fn run_with_principal<F, Fut>(&self, handler: F) -> Result<(), RastcpError>
    where
        F: Fn(Arc<Principal>, Vec<u8>) -> Fut + Send + Sync + Clone + 'static,
        Fut: Future<Output = Vec<u8>> + Send + 'static,
    {
        self.serve_all(handler).await
    }

    // New method that accepts a context object which is passed to each handler call
    pub async fn run_with_context<A, F, Fut>(
        &self,
        context: A,
        handler: F,
    ) -> Result<(), RastcpError>
    where
        A: Clone + Send + Sync + 'static,
        F: Fn(A, Vec<u8>) -> Fut + Send + Sync + Clone + 'static,
        Fut: Future<Output = Vec<u8>> + Send + 'static,
    {
        self.serve_all(move |_principal, data| handler(context.clone(), data))
            .await
    }

    /// [`TcpServer::run_with_context`] plus the caller's identity.
    pub async fn run_with_context_and_principal<A, F, Fut>(
        &self,
        context: A,
        handler: F,
    ) -> Result<(), RastcpError>
    where
        A: Clone + Send + Sync + 'static,
        F: Fn(A, Arc<Principal>, Vec<u8>) -> Fut + Send + Sync + Clone + 'static,
        Fut: Future<Output = Vec<u8>> + Send + 'static,
    {
        self.serve_all(move |principal, data| handler(context.clone(), principal, data))
            .await
    }

    /// [`TcpServer::run_with_context_and_principal`] plus a value that lives
    /// as long as the connection: a session.
    ///
    /// `open` makes the session once the connection's caller has
    /// authenticated, from the context, the caller and what the connection is
    /// ([`ConnectionInfo`]). Every request on that connection is handed the
    /// same session, and no request on another connection ever is: it is
    /// keyed on the connection, not on who is connected, so two connections
    /// of one user have two sessions.
    ///
    /// The session is dropped when the connection has ended **and** every
    /// request of it still running has finished. A `rastcp/2` connection
    /// that closes leaves its running handlers to finish on their own rather
    /// than cancelling them (a write carried out halfway is worse than one
    /// carried out unseen), and each of them holds the session, so whatever
    /// the session's `Drop` does (rolling back a transaction, say) happens
    /// after the last of them and never under one. On `rastcp/1` the handler
    /// runs on the connection's own task, so the session goes when that
    /// request is done. A handler that runs past the handler timeout on
    /// `rastcp/1` is dropped where it stands, and the session with it (see
    /// [`TcpServerBuilder::handler_timeout`]).
    pub async fn run_with_session<A, S, O, F, Fut>(
        &self,
        context: A,
        open: O,
        handler: F,
    ) -> Result<(), RastcpError>
    where
        A: Clone + Send + Sync + 'static,
        S: Send + Sync + 'static,
        O: Fn(&A, &Arc<Principal>, &ConnectionInfo) -> S + Send + Sync + Clone + 'static,
        F: Fn(A, Arc<Principal>, Arc<S>, Vec<u8>) -> Fut + Send + Sync + Clone + 'static,
        Fut: Future<Output = Vec<u8>> + Send + 'static,
    {
        self.serve_connections(move |principal, connection, _closer| {
            let session = Arc::new(open(&context, &principal, connection));
            let context = context.clone();
            let handler = handler.clone();
            move |data| handler(context.clone(), principal.clone(), session.clone(), data)
        })
        .await
    }

    /// [`TcpServer::run_with_session`], with the session also handed the
    /// connection's [`ConnectionCloser`]: what a session that must end its
    /// own connection (a gateway whose client's account moved, say) keeps.
    pub async fn run_with_closable_session<A, S, O, F, Fut>(
        &self,
        context: A,
        open: O,
        handler: F,
    ) -> Result<(), RastcpError>
    where
        A: Clone + Send + Sync + 'static,
        S: Send + Sync + 'static,
        O: Fn(&A, &Arc<Principal>, &ConnectionInfo, ConnectionCloser) -> S + Send + Sync + Clone + 'static,
        F: Fn(A, Arc<Principal>, Arc<S>, Vec<u8>) -> Fut + Send + Sync + Clone + 'static,
        Fut: Future<Output = Vec<u8>> + Send + 'static,
    {
        self.run_with_answers(context, open, handler).await
    }

    /// [`TcpServer::run_with_closable_session`], for answers of any type that
    /// gives its bytes.
    ///
    /// An answer is dropped once it
    /// has been written (one of 16 KiB or less: once it is copied to be),
    /// or when the connection ends before that. So one that counts its memory
    /// in its `Drop` counts it for as long as the client does not read it.
    pub async fn run_with_answers<A, S, O, F, Fut, R>(
        &self,
        context: A,
        open: O,
        handler: F,
    ) -> Result<(), RastcpError>
    where
        A: Clone + Send + Sync + 'static,
        S: Send + Sync + 'static,
        O: Fn(&A, &Arc<Principal>, &ConnectionInfo, ConnectionCloser) -> S + Send + Sync + Clone + 'static,
        F: Fn(A, Arc<Principal>, Arc<S>, Vec<u8>) -> Fut + Send + Sync + Clone + 'static,
        Fut: Future<Output = R> + Send + 'static,
        R: AsRef<[u8]> + Send + Sync + 'static,
    {
        self.serve_connections(move |principal, connection, closer| {
            let session = Arc::new(open(&context, &principal, connection, closer.clone()));
            let context = context.clone();
            let handler = handler.clone();
            move |data| handler(context.clone(), principal.clone(), session.clone(), data)
        })
        .await
    }

    // New method that accepts a mutable reference to a context through Arc<xutex::AsyncMutex<>>
    pub async fn run_with_shared_context<A, F, Fut>(
        &self,
        context: Arc<xutex::AsyncMutex<A>>,
        handler: F,
    ) -> Result<(), RastcpError>
    where
        A: Send + Sync + 'static,
        F: Fn(Arc<xutex::AsyncMutex<A>>, Vec<u8>) -> Fut + Send + Sync + Clone + 'static,
        Fut: Future<Output = Vec<u8>> + Send + 'static,
    {
        self.serve_all(move |_principal, data| handler(context.clone(), data))
            .await
    }

    /// Runs the credential exchange, if one was configured.
    ///
    /// Returns [`Principal::anonymous`] when it was not, so a server without an
    /// authenticator behaves exactly as it did before — but a server *with* one
    /// cannot reach the request loop without a principal, because the only way
    /// past this function is a principal or an error.
    async fn authenticate_connection(
        tls_stream: &mut ServerStream,
        authenticator: Option<&Arc<dyn ServerAuthenticator>>,
        auth_timeout: Duration,
        peer_addr: Peer,
        multiplexed: bool,
    ) -> Result<Principal, RastcpError> {
        let Some(authenticator) = authenticator else {
            return Ok(Principal::anonymous());
        };
        if !authenticator.required().await? {
            return Ok(Principal::anonymous());
        }

        // Derived before the stream is borrowed mutably, and derived at all
        // because an exchange that cannot bind itself to this connection must
        // fail rather than run unbound.
        let binding = tls_stream.channel_binding()?;
        let certificate = tls_stream.peer_certificate();

        let mut channel = AuthChannel::new(tls_stream, auth_timeout, binding, peer_addr)
            .with_peer_certificate(certificate)
            .with_multiplexed(multiplexed);

        // The whole exchange is bounded, not just each message: a peer that
        // answers every message just inside the per-message timeout could
        // otherwise hold a connection slot indefinitely.
        match tokio::time::timeout(auth_timeout, authenticator.authenticate(&mut channel)).await {
            Ok(result) => result,
            Err(_) => Err(RastcpError::AuthenticationError(format!(
                "{} did not finish authenticating within {:?}",
                peer_addr, auth_timeout
            ))),
        }
    }

    /// Writes out the replies that are waiting, under the connection's deadline.
    async fn send_replies(
        guard: &mut Guard,
        writer: &mut FrameWriter,
        tls_stream: &mut ServerStream,
    ) -> Result<(), RastcpError> {
        if writer.is_empty() {
            return Ok(());
        }

        guard
            .run(writer.flush(tls_stream), false)
            .await
            .unwrap_or(Err(RastcpError::ConnectionTimeout))
    }

    /// Records why a connection stopped yielding requests, at the level each
    /// reason deserves: a peer hanging up is ordinary, a malformed stream is
    /// not.
    fn log_read_end(peer_addr: Peer, e: RastcpError) {
        match e {
            RastcpError::ConnectionClosed => {
                info!("Connection closed by peer: {}", peer_addr);
            }
            RastcpError::Io(e) if e.kind() == std::io::ErrorKind::ConnectionReset => {
                info!("Connection reset by peer: {}", peer_addr);
            }
            RastcpError::Tls(e) => {
                warn!("TLS error from {}: {}", peer_addr, e);
            }
            // No complete request within the timeout: almost always a
            // connection that sat idle, which a pooled client's spare
            // connections do all day (on a plain connection, a peer stalled
            // part-way through a frame reads the same). Logged at ERROR, it
            // was a line a minute per idle connection for nothing wrong. The
            // client's next request opens another (`MuxClient::send`,
            // `reconnect_when_idle_closed`).
            RastcpError::ConnectionTimeout => {
                debug!("Closed a connection that sent no complete request within the timeout: {}", peer_addr);
            }
            e => {
                error!("Error reading from {}: {}", peer_addr, e);
            }
        }
    }

    /// The request loop of a plain (`rastcp/1`) connection: requests are
    /// handled one at a time, and answered in the order they arrived.
    async fn serve_in_order<H, Fut, R>(
        tls_stream: &mut ServerStream,
        guard: &mut Guard,
        peer_addr: Peer,
        handler: &H,
        max_message_size: usize,
        // The handler timeout, and whether it is the guard's own period.
        handler_timeout: Option<(Duration, bool)>,
    ) where
        H: Fn(Vec<u8>) -> Fut + Send + Sync,
        Fut: Future<Output = R> + Send,
        R: AsRef<[u8]> + Send + Sync,
    {
        let mut reader = FrameReader::new();
        let mut writer = FrameWriter::new();

        'connection: loop {
            // Nothing is owed to the peer at this point, so this is where the
            // connection may sit idle, and where a shutdown ends it: the peer
            // gets a close_notify and a clean EOF, instead of a socket that
            // dies under it and leaves it stuck in CLOSE_WAIT.
            let mut next = match guard
                .run(reader.frame(tls_stream, max_message_size), true)
                .await
            {
                Ok(next) => next,
                Err(Interrupted::Stopping) => {
                    debug!("Shutting down, closing connection to {}", peer_addr);
                    break;
                }
                Err(Interrupted::TimedOut) => Err(RastcpError::ConnectionTimeout),
            };

            // Then every request that has already arrived is served before
            // anything is written back, so a peer that sent several gets them
            // answered with one write. They are still handled one at a time
            // and in order: the replies carry nothing to match them to their
            // requests but their position.
            let mut served = 0usize;

            loop {
                let data = match next {
                    Ok(data) => data,
                    Err(e) => {
                        // The requests before this one were served, and their
                        // replies are still owed.
                        if let Err(e) = Self::send_replies(guard, &mut writer, tls_stream).await {
                            debug!("Failed to write response to {}: {}", peer_addr, e);
                        }
                        Self::log_read_end(peer_addr, e);
                        break 'connection;
                    }
                };

                debug!("Received {} bytes from {}", data.len(), peer_addr);

                // Not stoppable from here on: a request that was read is
                // answered, which is what lets a shutdown drain.
                let mut call = std::pin::pin!(handler(data));

                let response = match poll_once(call.as_mut()).await {
                    Some(response) => response,
                    None => {
                        // This one has to wait for something. The replies
                        // already made do not wait with it.
                        if let Err(e) = Self::send_replies(guard, &mut writer, tls_stream).await {
                            error!("Failed to write response to {}: {}", peer_addr, e);
                            break 'connection;
                        }

                        // A plain frame has no way to say "timed out", so a
                        // handler past its limit costs the connection. A
                        // server with no handler timeout waits for the
                        // answer instead, whatever it is.
                        let finished = match handler_timeout {
                            Some((_, true)) => guard.run(call, false).await.ok(),
                            Some((limit, false)) => tokio::time::timeout(limit, call).await.ok(),
                            None => guard.run_unbounded(call, false).await,
                        };
                        match finished {
                            Some(response) => response,
                            None => {
                                error!("Handler timed out for {}", peer_addr);
                                break 'connection;
                            }
                        }
                    }
                };

                let body: &[u8] = response.as_ref();
                debug!("Replying with {} bytes to {}", body.len(), peer_addr);

                let queued = match writer.queue(body) {
                    Ok(true) if !writer.is_full() => Ok(()),
                    Ok(true) => Self::send_replies(guard, &mut writer, tls_stream).await,
                    Ok(false) => guard
                        .run(writer.send_large(tls_stream, body), false)
                        .await
                        .unwrap_or(Err(RastcpError::ConnectionTimeout)),
                    Err(e) => Err(e),
                };

                if let Err(e) = queued {
                    error!("Failed to write response to {}: {}", peer_addr, e);
                    break 'connection;
                }

                // A stopping server finishes what it has read and reads no
                // more; the wait at the top of the outer loop closes.
                if guard.is_stopping() {
                    break;
                }

                served += 1;

                // Asking the connection for more costs a trip through the TLS
                // stream and the reactor even when the answer is no, and for a
                // peer that sends one request and waits it always is no. So
                // the question is put only to a peer that has shown it sends
                // ahead: more bytes are already here, or this batch is
                // already more than one request.
                if !reader.has_buffered() && served < 2 {
                    break;
                }

                match reader.frame_now(tls_stream, max_message_size).await {
                    Some(frame) => next = frame,
                    None => break,
                }
            }

            if let Err(e) = Self::send_replies(guard, &mut writer, tls_stream).await {
                error!("Failed to write response to {}: {}", peer_addr, e);
                break;
            }
        }
    }

    /// Queues a reply on a multiplexed connection, or writes it at once if it
    /// is too large to be worth copying.
    async fn reply(
        guard: &mut Guard,
        writer: &mut FrameWriter,
        tls_stream: &mut ServerStream,
        tag: Tag,
        payload: &[u8],
    ) -> Result<(), RastcpError> {
        if writer.queue_tagged(tag, payload)? {
            return Ok(());
        }

        guard
            .run(writer.send_large_tagged(tls_stream, tag, payload), false)
            .await
            .unwrap_or(Err(RastcpError::ConnectionTimeout))
    }

    /// The next thing a multiplexed connection has to deal with: a handler
    /// that finished, or — when `reading` — a request that arrived.
    ///
    /// Finished handlers first: a reply that is ready is a caller waiting.
    fn poll_event<R: Send + 'static>(
        reader: &mut FrameReader,
        tls_stream: &mut ServerStream,
        in_flight: &mut InFlight<R>,
        local: &mut Option<Local<R>>,
        cx: &mut std::task::Context<'_>,
        reading: bool,
        max_message_size: usize,
    ) -> std::task::Poll<Event<R>> {
        if !in_flight.is_empty() {
            if let std::task::Poll::Ready(Some(done)) = in_flight.poll_join_next_with_id(cx) {
                return std::task::Poll::Ready(Event::Done(done));
            }
        }

        if let Some(running) = local.as_mut() {
            let id = running.id;
            // Caught as a task's panic is caught by the runtime: the request
            // is answered as failed and the connection goes on.
            let polled = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| running.call.as_mut().poll(cx)));
            match polled {
                Ok(std::task::Poll::Pending) => {}
                Ok(std::task::Poll::Ready(answer)) => {
                    *local = None;
                    return std::task::Poll::Ready(Event::Local(id, Some(answer)));
                }
                Err(_) => {
                    *local = None;
                    return std::task::Poll::Ready(Event::Local(id, None));
                }
            }
        }

        if reading {
            if let std::task::Poll::Ready(frame) = reader.poll_tagged(tls_stream, cx, max_message_size) {
                return std::task::Poll::Ready(Event::Frame(frame));
            }
        }

        std::task::Poll::Pending
    }

    /// The request loop of a multiplexed (`rastcp/2`) connection.
    ///
    /// Every frame carries an id the client chose and the reply carries it
    /// back, so nothing here has to happen in order. Each request is handed to
    /// the runtime as a task of its own and the connection goes on reading;
    /// a reply is written when it is ready, whatever else was answered in
    /// between. That is what lets one connection carry many callers, and lets
    /// their requests run on every core instead of queueing behind each other.
    ///
    /// With `inline_handlers` the connection polls each handler once first
    /// and answers on the spot if that finished it; see
    /// [`TcpServerBuilder::inline_handlers`] for when that is and is not a
    /// good idea.
    #[allow(clippy::too_many_arguments)]
    async fn serve_multiplexed<H, Fut, R>(
        tls_stream: &mut ServerStream,
        guard: &mut Guard,
        peer_addr: Peer,
        handler: &H,
        max_message_size: usize,
        handler_timeout: Option<Duration>,
        keep_idle: bool,
        max_in_flight: usize,
        inline_handlers: bool,
        drive_alone: bool,
    ) where
        H: Fn(Vec<u8>) -> Fut + Send + Sync + Clone + 'static,
        Fut: Future<Output = R> + Send + 'static,
        R: AsRef<[u8]> + Send + Sync + 'static,
    {
        let mut reader = FrameReader::requests();
        let mut writer = FrameWriter::new();
        let mut in_flight = InFlight(JoinSet::new());
        // Which request each task is handling, for the one case where the
        // task cannot say so itself: it panicked.
        let mut ids: std::collections::HashMap<tokio::task::Id, u32> =
            std::collections::HashMap::new();
        // Where, with `inline_handlers`, a handler is polled for the first
        // time. One that finishes there leaves the cell to be used again, so
        // it costs no allocation; one that does not takes the cell with it to
        // its task.
        let mut cell: std::pin::Pin<Box<Option<Fut>>> = Box::pin(None);
        // With `drive_alone`, the one request this task is driving itself:
        // taken only when it arrived to a connection with nothing else in
        // flight or queued, and handed to `in_flight` when another frame
        // arrives (see [`TcpServerBuilder::drive_alone`]).
        let mut local = LocalSlot(None);
        // Set once the server is stopping: no more requests are read, the
        // ones being handled are answered, and then the connection closes.
        let mut draining = false;

        'connection: loop {
            if draining && in_flight.is_empty() && local.0.is_none() {
                debug!("Shutting down, closing connection to {}", peer_addr);
                break;
            }

            let reading = !draining && in_flight.len() < max_in_flight;
            let idle = in_flight.is_empty() && local.0.is_none();
            let wait = std::future::poll_fn(|cx| {
                Self::poll_event(&mut reader, tls_stream, &mut in_flight, &mut local.0, cx, reading, max_message_size)
            });

            // An idle connection is closed after the timeout, as a plain one
            // is, unless this server keeps them (`keep_idle_connections`). A connection with requests in flight is not idle however
            // long they take; each of them has the timeout to itself.
            let mut event = if idle && !keep_idle {
                match guard.run(wait, true).await {
                    Ok(event) => event,
                    Err(Interrupted::Stopping) => {
                        draining = true;
                        continue;
                    }
                    Err(Interrupted::TimedOut) => Event::Frame(Err(RastcpError::ConnectionTimeout)),
                }
            } else {
                match guard.run_unbounded(wait, !draining).await {
                    Some(event) => event,
                    None => {
                        draining = true;
                        continue;
                    }
                }
            };

            // Then everything else that is ready, before anything is written.
            let mut handled = 0usize;

            loop {
                let replied = match event {
                    Event::Frame(Err(e)) => {
                        // Replies already made are still owed.
                        if let Err(e) = Self::send_replies(guard, &mut writer, tls_stream).await {
                            debug!("Failed to write response to {}: {}", peer_addr, e);
                        }
                        Self::log_read_end(peer_addr, e);
                        break 'connection;
                    }
                    Event::Frame(Ok((tag, _))) if tag.kind != KIND_DATA => {
                        if let Err(e) = Self::send_replies(guard, &mut writer, tls_stream).await {
                            debug!("Failed to write response to {}: {}", peer_addr, e);
                        }
                        warn!("{} sent a frame of kind {} as a request", peer_addr, tag.kind);
                        break 'connection;
                    }
                    Event::Frame(Ok((tag, data))) if !inline_handlers => {
                        debug!("Received {} bytes from {}", data.len(), peer_addr);

                        // Another request: the one this task was driving
                        // is no longer alone, and goes to the runtime.
                        if let Some(Local { id, call }) = local.0.take() {
                            let task = in_flight.spawn(async move { (id, call.await) });
                            ids.insert(task.id(), id);
                        }
                        if drive_alone && in_flight.is_empty() && !reader.has_buffered() {
                            local.0 = Some(Local {
                                id: tag.id,
                                // Erased first, then timed: the handler's own
                                // future is proven `Send` at the coercion, as
                                // shallow as it can be (see [`Local`]).
                                call: {
                                    let erased: std::pin::Pin<Box<dyn Future<Output = R> + Send>> =
                                        Box::pin(handler(data));
                                    Box::pin(within_limit(handler_timeout, erased))
                                },
                            });
                            Ok(())
                        } else {
                        let handler = handler.clone();
                        let id = tag.id;
                        let task = in_flight.spawn(async move {
                            // Made here, in the task, and boxed: a handler's
                            // future can run to tens of kilobytes, and built
                            // on the connection it would be copied on its way
                            // into the task.
                            let call = Box::pin(handler(data));
                            (id, within_limit(handler_timeout, call).await)
                        });
                        ids.insert(task.id(), id);
                        Ok(())
                        }
                    }
                    Event::Local(id, Some(Some(response))) => {
                        debug!("Replying with {} bytes to {}", response.as_ref().len(), peer_addr);
                        Self::reply(guard, &mut writer, tls_stream, Tag::data(id), response.as_ref()).await
                    }
                    Event::Local(id, Some(None)) => {
                        error!("Handler timed out for {}", peer_addr);
                        Self::reply(guard, &mut writer, tls_stream, Tag { id, kind: KIND_TIMED_OUT }, &[]).await
                    }
                    Event::Local(id, None) => {
                        error!("Handler failed for {}: it panicked", peer_addr);
                        let tag = Tag { id, kind: KIND_FAILED };
                        Self::reply(guard, &mut writer, tls_stream, tag, b"the handler panicked").await
                    }
                    Event::Frame(Ok((tag, data))) => {
                        debug!("Received {} bytes from {}", data.len(), peer_addr);

                        cell.set(Some(handler(data)));
                        let first = match cell.as_mut().as_pin_mut() {
                            Some(call) => poll_once(call).await,
                            None => None,
                        };

                        match first {
                            Some(response) => {
                                cell.set(None);
                                Self::reply(guard, &mut writer, tls_stream, tag, response.as_ref()).await
                            }
                            None => {
                                let mut call = std::mem::replace(&mut cell, Box::pin(None));
                                let id = tag.id;
                                let task = in_flight.spawn(async move {
                                    let run = std::future::poll_fn(|cx| match call.as_mut().as_pin_mut() {
                                        Some(call) => call.poll(cx),
                                        None => std::task::Poll::Pending,
                                    });
                                    (id, within_limit(handler_timeout, run).await)
                                });
                                ids.insert(task.id(), id);
                                Ok(())
                            }
                        }
                    }
                    Event::Done(Ok((task, (id, Some(response))))) => {
                        ids.remove(&task);
                        debug!("Replying with {} bytes to {}", response.as_ref().len(), peer_addr);
                        Self::reply(guard, &mut writer, tls_stream, Tag::data(id), response.as_ref()).await
                    }
                    Event::Done(Ok((task, (id, None)))) => {
                        ids.remove(&task);
                        error!("Handler timed out for {}", peer_addr);
                        Self::reply(guard, &mut writer, tls_stream, Tag { id, kind: KIND_TIMED_OUT }, &[])
                            .await
                    }
                    Event::Done(Err(failure)) => match ids.remove(&failure.id()) {
                        // The request is answered, so its caller is not left
                        // waiting, and the connection's other requests are
                        // not made to pay for this one.
                        Some(id) => {
                            error!("Handler failed for {}: {}", peer_addr, failure);
                            let tag = Tag { id, kind: KIND_FAILED };
                            Self::reply(guard, &mut writer, tls_stream, tag, b"the handler panicked").await
                        }
                        None => Ok(()),
                    },
                };

                if let Err(e) = replied {
                    error!("Failed to write response to {}: {}", peer_addr, e);
                    break 'connection;
                }

                handled += 1;

                if writer.is_full() {
                    if let Err(e) = Self::send_replies(guard, &mut writer, tls_stream).await {
                        error!("Failed to write response to {}: {}", peer_addr, e);
                        break 'connection;
                    }
                }

                // Handlers that have finished cost nothing to ask about.
                if let Some(done) = in_flight.try_join_next_with_id() {
                    event = Event::Done(done);
                    continue;
                }

                if guard.is_stopping() {
                    draining = true;
                }

                // Asking the connection for more is not free; see the same
                // test in `serve_in_order`.
                let reading = !draining && in_flight.len() < max_in_flight;
                if !reading || (handled < 2 && !reader.has_buffered()) {
                    break;
                }

                let more = std::future::poll_fn(|cx| {
                    std::task::Poll::Ready(match reader.poll_tagged(tls_stream, cx, max_message_size) {
                        std::task::Poll::Ready(frame) => Some(frame),
                        std::task::Poll::Pending => None,
                    })
                })
                .await;

                match more {
                    Some(frame) => event = Event::Frame(frame),
                    None => break,
                }
            }

            if let Err(e) = Self::send_replies(guard, &mut writer, tls_stream).await {
                error!("Failed to write response to {}: {}", peer_addr, e);
                break;
            }
        }

    }

    /// Opens a TCP connection's TLS, or reads a unix connection's preamble:
    /// either way, what the connection is and which protocol it speaks.
    /// `None` when it was not opened properly, which has been logged.
    async fn open_connection(
        stream: Accepted,
        peer: Peer,
        acceptor: Option<TlsAcceptor>,
        handshake_timeout: Duration,
    ) -> Option<(ServerStream, Version)> {
        match stream {
            Accepted::Tcp(stream) => {
                // Disable Nagle's algorithm on the accepted connection. Linux
                // does NOT inherit TCP_NODELAY from the listener, so without
                // this an idle reused connection waits ~40 ms for the
                // delayed-ACK timer before the server's response is flushed.
                let _ = stream.set_nodelay(true);

                let Some(acceptor) = acceptor else {
                    error!("A TCP connection from {} reached a server with no TLS", peer);
                    return None;
                };

                debug!("Accepting TLS connection from {}", peer);

                // Apply timeout to TLS handshake to prevent hanging connections
                let tls_stream =
                    match tokio::time::timeout(handshake_timeout, acceptor.accept(stream)).await {
                        Ok(Ok(tls_stream)) => tls_stream,
                        Ok(Err(e)) => {
                            error!("TLS handshake failed with {}: {}", peer, e);
                            return None;
                        }
                        Err(_) => {
                            error!("TLS handshake timed out with {}", peer);
                            return None;
                        }
                    };
                debug!("TLS handshake completed with {}", peer);

                // The handshake settled which protocol this connection speaks.
                let version = if tls_stream.get_ref().1.alpn_protocol() == Some(ALPN_MULTIPLEXED) {
                    Version::Multiplexed
                } else {
                    Version::Plain
                };

                Some((ServerStream::Tls(tls_stream), version))
            }
            #[cfg(unix)]
            Accepted::Unix(mut stream) => {
                use tokio::io::AsyncReadExt;

                // What the TLS handshake would have named: which protocol the
                // client speaks. Under the same timeout, so a connection that
                // says nothing does not hold its slot.
                let mut preamble = [0u8; PREAMBLE_LEN];
                let read =
                    tokio::time::timeout(handshake_timeout, stream.read_exact(&mut preamble))
                        .await;

                match read {
                    Ok(Ok(_)) => {}
                    Ok(Err(e)) => {
                        debug!("{} closed before naming a protocol: {}", peer, e);
                        return None;
                    }
                    Err(_) => {
                        error!("{} did not name a protocol in time", peer);
                        return None;
                    }
                }

                match Version::from_identifier(&preamble) {
                    Some(version) => Some((ServerStream::Unix(stream), version)),
                    None => {
                        warn!(
                            "{} opened with {:?}, which is not a protocol this server speaks",
                            peer,
                            String::from_utf8_lossy(&preamble)
                        );
                        None
                    }
                }
            }
        }
    }

    /// One accepted socket, from handshake to close.
    async fn serve_connection<M, H, Fut, R>(
        stream: Accepted,
        peer_addr: Peer,
        acceptor: Option<TlsAcceptor>,
        handshake_timeout: Duration,
        auth_timeout: Duration,
        request_timeout: Duration,
        handler_timeout: Option<Duration>,
        keep_idle: Option<Duration>,
        max_message_size: usize,
        max_in_flight: usize,
        inline_handlers: bool,
        drive_alone: bool,
        authenticator: Option<Arc<dyn ServerAuthenticator>>,
        // Its place among those that have not logged in.
        place: Option<Box<dyn Admitted>>,
        shutdown: StopListener,
        open: M,
    ) -> Result<(), RastcpError>
    where
        M: Fn(Arc<Principal>, &ConnectionInfo, &ConnectionCloser) -> H,
        H: Fn(Vec<u8>) -> Fut + Send + Sync + Clone + 'static,
        Fut: Future<Output = R> + Send + 'static,
        R: AsRef<[u8]> + Send + Sync + 'static,
    {
        // Before TLS takes the stream: a second handle on the socket, for a
        // handler to ask whether its client is still there (`peer`).
        #[cfg(unix)]
        let probe = {
            use std::os::fd::AsFd;
            match &stream {
                Accepted::Tcp(s) => crate::peer::PeerProbe::of(s.as_fd()),
                Accepted::Unix(s) => crate::peer::PeerProbe::of(s.as_fd()),
            }
            .map(Arc::new)
        };
        #[cfg(not(unix))]
        let probe: Option<Arc<crate::peer::PeerProbe>> = None;
        if let (Some(quiet), Accepted::Tcp(s)) = (keep_idle, &stream)
            && let Err(e) = crate::net::probe_when_quiet(s, quiet)
        {
            debug!("No keepalive on the connection from {}: {}", peer_addr, e);
        }
        let entering = async {
            let (mut tls_stream, version) =
                Self::open_connection(stream, peer_addr, acceptor, handshake_timeout).await?;

            match Self::authenticate_connection(
                &mut tls_stream,
                authenticator.as_ref(),
                auth_timeout,
                peer_addr,
                version == Version::Multiplexed,
            )
            .await
            {
                Ok(principal) => Some((tls_stream, version, Arc::new(principal))),
                Err(e) => {
                    // At info, not error: a refused credential is an ordinary
                    // event on a public listener, and logging it loudly is how a
                    // log becomes noise nobody reads.
                    info!("Refused {}: {}", peer_addr, e);
                    // The peer is told by the exchange itself, which has already
                    // written whatever it wants to say; all that is left is to
                    // close cleanly instead of dropping the socket.
                    let _ = tokio::time::timeout(auth_timeout, tls_stream.shutdown()).await;
                    None
                }
            }
        };
        let entered = match &place {
            None => entering.await,
            Some(place) => tokio::select! {
                biased;
                entered = entering => entered,
                _ = place.ended() => {
                    debug!("{} had not logged in when its place was needed", peer_addr);
                    None
                }
            },
        };
        drop(place);
        let Some((mut tls_stream, version, principal)) = entered else {
            return Ok(());
        };

        if !principal.is_anonymous() {
            debug!("{} authenticated as {}", peer_addr, principal);
        }

        // What serves this connection, made now that its caller is known:
        // with `run_with_session`, this is where the connection's session
        // is opened.
        let connection = ConnectionInfo {
            peer: peer_addr,
            multiplexed: version == Version::Multiplexed,
        };
        let own = crate::interrupt::StopSignal::new();
        let closer = ConnectionCloser(own.clone());
        let handler = {
            let handler = open(principal, &connection, &closer);
            move |data: Vec<u8>| crate::peer::scope(probe.clone(), handler(data))
        };

        // One stop listener and one timer for the life of the connection, in
        // place of a timer per read, per handler call and per write.
        let mut guard = Guard::new(shutdown, request_timeout).with_own(own.listen());

        if version == Version::Multiplexed {
            Self::serve_multiplexed(
                &mut tls_stream,
                &mut guard,
                peer_addr,
                &handler,
                max_message_size,
                handler_timeout,
                keep_idle.is_some(),
                max_in_flight,
                inline_handlers,
                drive_alone,
            )
            .await;
        } else {
            Self::serve_in_order(
                &mut tls_stream,
                &mut guard,
                peer_addr,
                &handler,
                max_message_size,
                handler_timeout.map(|limit| (limit, limit == request_timeout)),
            )
            .await;
        }

        // Before the TLS close, which waits on the peer: a session this
        // connection held (`run_with_session`) is let go now, so whatever its
        // end does is not held up by a peer slow to answer close_notify. Any
        // handler of it still running holds its own reference.
        drop(handler);

        // Explicit shutdown to ensure clean TLS termination. It writes, so a
        // peer that reads nothing has the time of any write for it: without
        // that its connection stayed, and its place with it.
        match tokio::time::timeout(request_timeout, tls_stream.shutdown()).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => debug!("TLS shutdown error with {}: {}", peer_addr, e),
            Err(_) => debug!("{} did not take the end of its connection in time", peer_addr),
        }

        debug!("Connection handler completed for {}", peer_addr);
        Ok(())
    }
}

/// Ends one connection as a server shutdown ends them all: no request is
/// read after it, the ones already running finish and are answered, then
/// the connection closes ([`TcpServer::run_with_closable_session`]).
#[derive(Clone)]
pub struct ConnectionCloser(Arc<crate::interrupt::StopSignal>);

impl ConnectionCloser {
    pub fn close(&self) {
        self.0.stop();
    }

    pub fn is_closing(&self) -> bool {
        self.0.is_stopping()
    }
}

impl std::fmt::Debug for ConnectionCloser {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectionCloser").field("closing", &self.is_closing()).finish()
    }
}

/// What a connection is, as a session opened for it
/// ([`TcpServer::run_with_session`]) is told.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct ConnectionInfo {
    /// Who is at the other end.
    pub peer: Peer,
    /// Whether the connection speaks `rastcp/2`: many requests in flight at
    /// once, handled concurrently and answered in any order, usually from
    /// several unrelated callers sharing it. On `rastcp/1` (`false`) the
    /// requests are handled one at a time, in the order they arrived.
    pub multiplexed: bool,
}

/// One connection's share of the server's connection count.
struct OpenConnection(Arc<CacheGuard<std::sync::atomic::AtomicUsize>>);

impl Drop for OpenConnection {
    fn drop(&mut self) {
        let remaining = self.0.fetch_sub(1, std::sync::atomic::Ordering::Relaxed) - 1;
        debug!("Connection closed. Active connections: {}", remaining);
    }
}

/// The handlers of one multiplexed connection that are running as tasks: each
/// yields the id of its request and its reply, or `None` if it ran out of
/// time.
///
/// Dropping a `JoinSet` cancels its tasks, each wherever it happened to be
/// waiting. This lets them go instead, on every way out of the connection —
/// a lost peer, an error, a panic — so a request that was begun is finished,
/// as the handler of a plain connection is finished before a lost peer is
/// even noticed.
struct InFlight<R: Send + 'static>(JoinSet<(u32, Option<R>)>);

impl<R: Send + 'static> Drop for InFlight<R> {
    fn drop(&mut self) {
        self.0.detach_all();
    }
}

impl<R: Send + 'static> std::ops::Deref for InFlight<R> {
    type Target = JoinSet<(u32, Option<R>)>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<R: Send + 'static> std::ops::DerefMut for InFlight<R> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

/// What a multiplexed connection wakes up for.
enum Event<R> {
    /// A request, or the reason there will be no more.
    Frame(Result<(Tag, Vec<u8>), RastcpError>),
    /// A handler finished, or panicked.
    Done(Result<(tokio::task::Id, (u32, Option<R>)), tokio::task::JoinError>),
    /// The request the connection was driving itself (`drive_alone`)
    /// finished: its id, and `Some(answer)` (`None` inside when it timed
    /// out), or `None` when it panicked.
    Local(u32, Option<Option<R>>),
}

/// The one request a multiplexed connection drives on its own task
/// ([`TcpServerBuilder::drive_alone`]), under the handler timeout. Boxed, so
/// it moves to a task of its own without being copied.
///
/// Held as a trait object rather than as `Fut`: the connection's own future
/// then does not carry the handler's whole future type inside it, which
/// took the compiler past its recursion limit proving that the database
/// server's future is `Send`.
struct Local<R> {
    id: u32,
    call: LocalCall<R>,
}

type LocalCall<R> = std::pin::Pin<Box<dyn Future<Output = Option<R>> + Send + 'static>>;

/// `call`'s answer, or `None` when it ran past `limit`. No limit waits for
/// the answer, and costs no timer.
async fn within_limit<F: Future>(limit: Option<Duration>, call: F) -> Option<F::Output> {
    match limit {
        Some(limit) => tokio::time::timeout(limit, call).await.ok(),
        None => Some(call.await),
    }
}

/// Where a connection keeps its [`Local`] request. Dropped with one still in
/// it (a lost peer, an error, a panic of the connection's task), it lets the
/// request finish as a task rather than cancelling it wherever it waits, as
/// [`InFlight`] lets its tasks go.
struct LocalSlot<R: Send + 'static>(Option<Local<R>>);

impl<R: Send + 'static> Drop for LocalSlot<R> {
    fn drop(&mut self) {
        if let Some(Local { call, .. }) = self.0.take() {
            if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                drop(runtime.spawn(async move {
                    let _ = call.await;
                }));
            }
        }
    }
}

/// Polls `future` once: its output if it had one ready, `None` if it has to
/// wait. The task is left registered with whatever the future is waiting for,
/// so polling it again later loses nothing.
async fn poll_once<F: Future>(mut future: std::pin::Pin<&mut F>) -> Option<F::Output> {
    std::future::poll_fn(|cx| {
        std::task::Poll::Ready(match future.as_mut().poll(cx) {
            std::task::Poll::Ready(output) => Some(output),
            std::task::Poll::Pending => None,
        })
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_max_connections_caps_requested_limit_to_budget() {
        let max_connections = normalize_max_connections_with_budget(Some(5_000), 64);

        assert_eq!(max_connections, 64);
    }

    #[test]
    fn a_server_binds_ipv6_as_well_as_ipv4() {
        // A shard's rshard port on its public IPv6 address: this was refused
        // with EAFNOSUPPORT while every socket was made IPv4.
        let v6 = TcpServerBuilder::bind_socket("::1", 0, false).expect("an IPv6 listener on ::1");
        assert!(v6.local_addr().unwrap().is_ipv6());
        let v4 = TcpServerBuilder::bind_socket("127.0.0.1", 0, false).expect("an IPv4 listener");
        assert!(v4.local_addr().unwrap().is_ipv4());
    }

    #[test]
    fn normalize_max_connections_uses_default_when_unset() {
        let max_connections = normalize_max_connections_with_budget(None, 2_048);

        assert_eq!(max_connections, DEFAULT_MAX_CONNECTIONS);
    }
}
