//! Listener plumbing shared by the protocols served beside SQL: the Redis
//! protocol (`kv_cache`) and the broker's native, Kafka, AMQP and MQTT ports.
//!
//! - [`bind`] binds a TCP port, a unix socket, or both. The socket goes
//!   first, because it is the one most likely to be refused.
//! - [`Sock`] is a connection over TCP, TLS over TCP, or a unix socket, as
//!   one `AsyncRead + AsyncWrite`.
//! - [`serve_per_core`] runs connections on one I/O thread per core. Each
//!   thread has its own current-thread runtime, and the accept loop deals
//!   connections out round-robin (see `kv_cache::resp::serve` for why that
//!   beats a work-stealing runtime here).

use std::io;

use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;

/// How long a TLS client has to finish its handshake, from accept.
pub const TLS_HANDSHAKE: std::time::Duration = std::time::Duration::from_secs(10);

/// How long a client has to log in on the ports that always bound it: 30 s,
/// and less where customers share the server (`core::arrivals`).
#[cfg(feature = "broker")]
pub(crate) fn login_time() -> std::time::Duration {
    crate::core::arrivals::login_time(std::time::Duration::from_secs(30))
}

tokio::task_local! {
    /// The running connection while it has not logged in.
    static ARRIVAL: std::cell::RefCell<Option<crate::core::arrivals::Arrival>>;
    /// The end of the running connection.
    static CONNECTION_END: std::sync::Arc<ConnectionEnd>;
}

/// Whether a connection is ended by the server ([`end_sessions_of`]), and
/// the task to wake for it.
#[derive(Default)]
struct ConnectionEnd {
    ended: std::sync::atomic::AtomicBool,
    task: futures::task::AtomicWaker,
}

/// The connections logged in to a database that can be dropped, by its id
/// and a number of their own.
static ATTACHED: parking_lot::Mutex<std::collections::BTreeMap<(u64, u64), std::sync::Arc<ConnectionEnd>>> =
    parking_lot::Mutex::new(std::collections::BTreeMap::new());

/// One connection in [`ATTACHED`], out of it when dropped.
struct Listed((u64, u64));

impl Listed {
    /// The running connection, logged in to the database `id`. `None` for a
    /// login no connection of these ports made.
    fn new(id: u64) -> Option<Listed> {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let end = CONNECTION_END.try_with(|end| end.clone()).ok()?;
        let key = (id, NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed));
        ATTACHED.lock().insert(key, end);
        Some(Listed(key))
    }
}

impl Drop for Listed {
    fn drop(&mut self) {
        ATTACHED.lock().remove(&self.0);
    }
}

/// Ends the connections of these ports that are logged in to the database
/// `id`, as `DROP DATABASE … WITH (FORCE)` ends its SQL sessions: each stops
/// where it waits ([`until_ended`]) and is closed. How many there were.
pub(crate) fn end_sessions_of(id: u64) -> usize {
    let ends: Vec<_> = ATTACHED.lock().range((id, 0)..=(id, u64::MAX)).map(|(_, end)| end.clone()).collect();
    for end in &ends {
        end.ended.store(true, std::sync::atomic::Ordering::Release);
        end.task.wake();
    }
    ends.len()
}

/// What the running connection does for its client, stopped where it waits
/// once the server ends the connection ([`end_sessions_of`]): `None`. Only
/// this is stopped, not the connection, which then leaves its subscriptions
/// and queues as it does when its client goes.
pub(crate) async fn until_ended<F: std::future::Future>(serving: F) -> Option<F::Output> {
    let end = CONNECTION_END.try_with(|end| end.clone()).unwrap_or_default();
    let mut serving = std::pin::pin!(serving);
    std::future::poll_fn(|cx| {
        if let std::task::Poll::Ready(out) = serving.as_mut().poll(cx) {
            return std::task::Poll::Ready(Some(out));
        }
        // Before the flag is read: an end between the two wakes it.
        end.task.register(cx.waker());
        match end.ended.load(std::sync::atomic::Ordering::Acquire) {
            true => std::task::Poll::Ready(None),
            false => std::task::Poll::Pending,
        }
    })
    .await
}

/// `connection` of `peer`, counted among its address's connections that have
/// not logged in until it has ([`logged_in`]) or ends; `None` when the
/// address has as many as it may.
pub(crate) fn arriving<F: std::future::Future>(
    peer: &str,
    port: &'static str,
    connection: F,
) -> Option<impl std::future::Future<Output = F::Output> + use<F>> {
    let from = crate::core::arrivals::address_of(peer);
    let arrival = crate::core::arrivals::arrive(from, port)?;
    let connection = ARRIVAL.scope(std::cell::RefCell::new(Some(arrival)), connection);
    let connection = CONNECTION_END.scope(Default::default(), connection);
    Some(crate::core::arrivals::FROM.scope(from, connection))
}

/// The running connection has logged in, or its port asks for no login.
pub(crate) fn logged_in() {
    let _ = ARRIVAL.try_with(|a| a.borrow_mut().take());
}

/// Where and how a protocol is served on a unix socket.
#[derive(Clone, Debug)]
pub struct SocketSpec {
    pub path: std::path::PathBuf,
    /// The file's permissions; connecting needs write permission.
    pub mode: u32,
    /// The group that owns the file, so that its members may connect.
    pub group: Option<u32>,
}

impl SocketSpec {
    /// Whether users outside the file's owner and group can connect.
    pub fn admits_others(&self) -> bool {
        self.mode & 0o007 != 0
    }
}

/// What [`bind`] bound: a TCP listener, a unix socket, or both.
pub struct Listeners {
    pub(crate) tcp: Option<TcpListener>,
    #[cfg(unix)]
    pub(crate) unix: Option<(tokio::net::UnixListener, rastcp::net::SocketFile)>,
}

impl Listeners {
    /// The TCP port actually bound, if any — the kernel's choice when `0`
    /// was asked for.
    pub fn tcp_port(&self) -> Option<u16> {
        self.tcp.as_ref().and_then(|l| l.local_addr().ok()).map(|a| a.port())
    }

    pub fn has_tcp(&self) -> bool {
        self.tcp.is_some()
    }

    /// The unix socket's path, if one is bound.
    pub fn socket_path(&self) -> Option<std::path::PathBuf> {
        #[cfg(unix)]
        {
            self.unix.as_ref().map(|(_, f)| f.path().to_path_buf())
        }
        #[cfg(not(unix))]
        {
            None
        }
    }

    /// The next connection from either listener.
    pub async fn accept(&self) -> io::Result<(StdSock, String)> {
        #[cfg(unix)]
        {
            tokio::select! {
                accepted = accept_tcp(self.tcp.as_ref()) => accepted,
                accepted = accept_unix(self.unix.as_ref()) => accepted,
            }
        }
        #[cfg(not(unix))]
        {
            accept_tcp(self.tcp.as_ref()).await
        }
    }
}

/// Whether `addr` is a loopback address (or `localhost`): where an
/// unauthenticated listener may bind.
pub fn is_loopback(addr: &str) -> bool {
    addr.parse::<std::net::IpAddr>().map(|ip| ip.is_loopback()).unwrap_or(addr == "localhost")
}

/// Binds `port` on `addr` and/or the unix `socket`.
pub async fn bind(addr: &str, port: Option<u16>, socket: Option<&SocketSpec>) -> io::Result<Listeners> {
    // The socket first: it is the one most likely to be refused (a live
    // server on the path, a file that is not a socket), and refusing it should
    // not leave a TCP port bound behind.
    #[cfg(unix)]
    let unix = match socket {
        Some(socket) => {
            let (listener, file) =
                rastcp::net::SocketFile::bind(&socket.path, socket.mode, socket.group)
                    .map_err(|e| io::Error::other(e.to_string()))?;
            Some((tokio::net::UnixListener::from_std(listener)?, file))
        }
        None => None,
    };
    #[cfg(not(unix))]
    if socket.is_some() {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "unix sockets are not supported on this platform",
        ));
    }

    let tcp = match port {
        Some(port) if addr.contains(':') && !addr.starts_with('[') => Some(rastcp::bind::tcp(&format!("[{addr}]:{port}")).await?),
        Some(port) => Some(rastcp::bind::tcp(&format!("{addr}:{port}")).await?),
        None => None,
    };

    Ok(Listeners {
        tcp,
        #[cfg(unix)]
        unix,
    })
}

/// A connection on its way to the I/O thread that will own it, out of the
/// accepting runtime's reactor.
pub enum StdSock {
    Tcp(std::net::TcpStream),
    #[cfg(unix)]
    Unix(std::os::unix::net::UnixStream),
}

/// A client connection: TCP, TLS over TCP, or a unix socket.
pub enum Sock {
    Tcp(TcpStream),
    /// Boxed: the session state is a few kilobytes, and the plain variants
    /// are a descriptor.
    Tls(Box<tokio_rustls::server::TlsStream<TcpStream>>),
    #[cfg(unix)]
    Unix(tokio::net::UnixStream),
}

impl Sock {
    pub fn from_std(socket: StdSock) -> io::Result<Sock> {
        Ok(match socket {
            StdSock::Tcp(socket) => Sock::Tcp(TcpStream::from_std(socket)?),
            #[cfg(unix)]
            StdSock::Unix(socket) => Sock::Unix(tokio::net::UnixStream::from_std(socket)?),
        })
    }

    pub async fn readable(&self) -> io::Result<()> {
        match self {
            Sock::Tcp(sock) => sock.readable().await,
            // The TCP socket under the session: bytes there are a record
            // (the client's next command, or its close) or the end.
            Sock::Tls(tls) => tls.get_ref().0.readable().await,
            #[cfg(unix)]
            Sock::Unix(sock) => sock.readable().await,
        }
    }

    /// Looks at the next byte without taking it and without waiting for
    /// one: `Some(0)` when the client has closed its end, `Some(1)` when a
    /// byte is there, `None` when nothing is (a readiness that promised data
    /// it did not have, which Windows' emulated readiness gives). An awaited
    /// `peek` used to sit there instead: a client parked in BLPOP stopped
    /// answering, past its wake-up and its own timeout, until its next byte.
    /// Seeing nothing clears the readiness, so the next `readable` waits.
    ///
    /// Under TLS this looks at the TCP socket: a client that closes sends a
    /// `close_notify` record before its FIN, which reads as data, so a closed
    /// TLS client parked in a blocking pop is noticed at its timeout or at
    /// its wake-up rather than at once.
    pub fn try_peek_byte(&self) -> Option<io::Result<usize>> {
        let mut byte = [0u8; 1];
        let tcp = match self {
            Sock::Tcp(sock) => Some(sock),
            Sock::Tls(tls) => Some(tls.get_ref().0),
            #[cfg(unix)]
            Sock::Unix(_) => None,
        };
        match self {
            Sock::Tcp(_) | Sock::Tls(_) => {
                let sock = tcp.expect("a TCP socket");
                let waker = std::task::Waker::noop();
                let mut cx = std::task::Context::from_waker(waker);
                let mut buf = tokio::io::ReadBuf::new(&mut byte);
                match sock.poll_peek(&mut cx, &mut buf) {
                    std::task::Poll::Ready(r) => Some(r),
                    std::task::Poll::Pending => None,
                }
            }
            // tokio's unix stream has no `peek`; the socket has, through
            // `recv` with MSG_PEEK on its descriptor.
            #[cfg(unix)]
            Sock::Unix(sock) => {
                use std::os::fd::AsRawFd;
                let peeked = sock.try_io(tokio::io::Interest::READABLE, || {
                    // SAFETY: a one-byte buffer owned here, and a
                    // descriptor the stream keeps open for the call.
                    let n = unsafe {
                        libc::recv(
                            sock.as_raw_fd(),
                            byte.as_mut_ptr().cast(),
                            1,
                            libc::MSG_PEEK | libc::MSG_DONTWAIT,
                        )
                    };
                    if n < 0 {
                        Err(io::Error::last_os_error())
                    } else {
                        Ok(n as usize)
                    }
                });
                match peeked {
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => None,
                    r => Some(r),
                }
            }
        }
    }
}

impl tokio::io::AsyncRead for Sock {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        match self.get_mut() {
            Sock::Tcp(sock) => std::pin::Pin::new(sock).poll_read(cx, buf),
            Sock::Tls(tls) => std::pin::Pin::new(tls.as_mut()).poll_read(cx, buf),
            #[cfg(unix)]
            Sock::Unix(sock) => std::pin::Pin::new(sock).poll_read(cx, buf),
        }
    }
}

impl tokio::io::AsyncWrite for Sock {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        match self.get_mut() {
            Sock::Tcp(sock) => std::pin::Pin::new(sock).poll_write(cx, buf),
            Sock::Tls(tls) => std::pin::Pin::new(tls.as_mut()).poll_write(cx, buf),
            #[cfg(unix)]
            Sock::Unix(sock) => std::pin::Pin::new(sock).poll_write(cx, buf),
        }
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        match self.get_mut() {
            Sock::Tcp(sock) => std::pin::Pin::new(sock).poll_flush(cx),
            Sock::Tls(tls) => std::pin::Pin::new(tls.as_mut()).poll_flush(cx),
            #[cfg(unix)]
            Sock::Unix(sock) => std::pin::Pin::new(sock).poll_flush(cx),
        }
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        match self.get_mut() {
            Sock::Tcp(sock) => std::pin::Pin::new(sock).poll_shutdown(cx),
            Sock::Tls(tls) => std::pin::Pin::new(tls.as_mut()).poll_shutdown(cx),
            #[cfg(unix)]
            Sock::Unix(sock) => std::pin::Pin::new(sock).poll_shutdown(cx),
        }
    }
}

/// The next connection on `listener`, or never if there is none.
pub async fn accept_tcp(listener: Option<&TcpListener>) -> io::Result<(StdSock, String)> {
    let Some(listener) = listener else {
        return std::future::pending().await;
    };
    let (socket, peer) = listener.accept().await?;
    let _ = socket.set_nodelay(true);
    // Leaves this runtime's epoll; the worker registers it with its own.
    Ok((StdSock::Tcp(socket.into_std()?), peer.to_string()))
}

#[cfg(unix)]
pub async fn accept_unix(
    listener: Option<&(tokio::net::UnixListener, rastcp::net::SocketFile)>,
) -> io::Result<(StdSock, String)> {
    let Some((listener, file)) = listener else {
        return std::future::pending().await;
    };
    let (socket, _) = listener.accept().await?;
    // Named as Redis names a unix client in CLIENT LIST: the path, port 0.
    Ok((StdSock::Unix(socket.into_std()?), format!("{}:0", file.path().display())))
}


/// A TLS handshake on a fresh TCP connection, bounded by [`TLS_HANDSHAKE`].
/// `None` (logged under `what`) when the client failed or took too long; any
/// other connection is returned as it came.
pub async fn tls_accept(
    socket: Sock,
    tls: Option<&tokio_rustls::TlsAcceptor>,
    peer: &str,
    what: &str,
) -> Option<Sock> {
    match (socket, tls) {
        (Sock::Tcp(tcp), Some(tls)) => match tokio::time::timeout(TLS_HANDSHAKE, tls.accept(tcp)).await {
            Ok(Ok(session)) => Some(Sock::Tls(Box::new(session))),
            Ok(Err(e)) => {
                log::warn!("{what}: TLS handshake with {peer} failed: {e}");
                None
            }
            Err(_) => {
                log::warn!("{what}: {peer} did not finish its TLS handshake within {TLS_HANDSHAKE:?}");
                None
            }
        },
        (socket, _) => Some(socket),
    }
}

/// Connections being served by the protocols of this module's callers.
static LIVE: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// One connection counted in [`LIVE`], from its accept to its end.
pub struct LiveConnection(());

impl LiveConnection {
    #[allow(clippy::new_without_default)]
    pub fn new() -> LiveConnection {
        LIVE.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        LiveConnection(())
    }
}

impl Drop for LiveConnection {
    fn drop(&mut self) {
        LIVE.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}

/// Waits, at most `limit`, for the connections these protocols still serve
/// once their accept loops ended ([`end_connections`]). Returns how many are
/// left.
pub async fn drain(limit: std::time::Duration) -> usize {
    let deadline = tokio::time::Instant::now() + limit;
    loop {
        let left = LIVE.load(std::sync::atomic::Ordering::Acquire);
        if left == 0 || tokio::time::Instant::now() >= deadline {
            return left;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

/// At a stop, after the accept loop: every connection of `listeners` runs
/// what its client had sent and ends. Waits until all have, for the caller to
/// keep its I/O threads until then ([`drain`] bounds the process's wait).
pub async fn end_connections(listeners: &Listeners, name: &str) {
    #[cfg(unix)]
    {
        let ports: Vec<u16> = listeners.tcp_port().into_iter().collect();
        let paths: Vec<std::path::PathBuf> = listeners.socket_path().into_iter().collect();
        if let Err(e) = rastcp::handover::end_reads(&ports, &paths) {
            log::warn!("{name}: the open connections are cut at the end of the process: {e}");
        }
    }
    #[cfg(not(unix))]
    let _ = (listeners, name);
    drain(std::time::Duration::from_secs(365 * 24 * 3600)).await;
}

/// Accepts connections until a listener fails or the process stops, running each on one of
/// `threads` I/O threads named `<name>-io-<n>`. `handler` is called on the
/// connection's own thread, inside its runtime.
pub async fn serve_per_core<F, Fut>(
    listeners: Listeners,
    name: &'static str,
    threads: usize,
    handler: F,
) -> io::Result<()>
where
    F: Fn(Sock, String) -> Fut + Send + Sync + Clone + 'static,
    Fut: std::future::Future<Output = ()> + 'static,
{
    let threads = threads.max(1);
    let mut workers = Vec::with_capacity(threads);
    for i in 0..threads {
        let (tx, mut rx) = mpsc::unbounded_channel::<(StdSock, String, LiveConnection)>();
        let handler = handler.clone();
        let label = name.to_string();
        std::thread::Builder::new().name(format!("{name}-io-{i}")).spawn(move || {
            let runtime = match tokio::runtime::Builder::new_current_thread().enable_all().build() {
                Ok(rt) => rt,
                Err(e) => {
                    log::error!("{label}: I/O thread {i} could not start: {e}");
                    return;
                }
            };
            let local = tokio::task::LocalSet::new();
            local.block_on(&runtime, async move {
                while let Some((socket, peer, live)) = rx.recv().await {
                    let Ok(socket) = Sock::from_std(socket) else { continue };
                    if let Some(connection) = arriving(&peer, name, handler(socket, peer.clone())) {
                        tokio::task::spawn_local(async move {
                            let _live = live;
                            connection.await;
                        });
                    }
                }
            });
        })?;
        workers.push(tx);
    }
    let mut next = 0usize;
    loop {
        let (socket, peer) = tokio::select! {
            biased;
            _ = crate::shutdown::stopping() => break,
            accepted = listeners.accept() => accepted?,
        };
        if let Err(refused) = workers[next % threads].send((socket, peer, LiveConnection::new())) {
            log::error!("{name}: I/O thread {} is gone; refusing a connection from {}", next % threads, refused.0.1);
        }
        next = next.wrapping_add(1);
    }
    end_connections(&listeners, name).await;
    Ok(())
}

/// One I/O thread per CPU this process may run on, unless `threads` says.
pub fn default_threads(threads: Option<usize>) -> usize {
    threads.unwrap_or_else(|| std::thread::available_parallelism().map_or(4, |n| n.get())).max(1)
}

/// Why a login failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LoginError {
    /// No such role, it may not log in, or the password is wrong or past its
    /// `VALID UNTIL`. One answer for all of these, so a client cannot tell
    /// which.
    Denied,
    /// The role is fine, but has no CONNECT on the database, the tenancy
    /// policy keeps it off this protocol, or its database has all the
    /// connections it may.
    NotAdmitted(String),
}

/// The databases a port serves: the one a plain login reaches (the
/// server's default database), and the catalogue a `role@database` login
/// picks another from. Without a catalogue (an embedded server, a test of
/// one database) every login reaches the default.
#[derive(Clone)]
pub struct Served {
    pub default: rclite::Arc<crate::core::database::Database>,
    pub catalog: Option<rclite::Arc<crate::core::database::catalog::DatabaseCatalog>>,
}

impl Served {
    pub fn new(
        default: rclite::Arc<crate::core::database::Database>,
        catalog: Option<rclite::Arc<crate::core::database::catalog::DatabaseCatalog>>,
    ) -> Served {
        Served { default, catalog }
    }

    /// The role and the database a login name names, and the session held
    /// on that database for the connection's life (`DROP DATABASE` counts
    /// it). `explicit` is a database the protocol named on its own (AMQP's
    /// virtual host); a login name ending in `@` and that same name is the
    /// role before it. Otherwise `role@database` picks `database` when the
    /// catalogue has one by that name, and any other name is a role of the
    /// default database, whole (a role may have `@` in its name). `None`:
    /// `explicit` names no database.
    fn resolve(
        &self,
        login: &str,
        explicit: Option<&str>,
    ) -> Option<(String, rclite::Arc<crate::core::database::Database>, Option<crate::core::database::catalog::SessionGuard>)> {
        let attach = |name: &str| {
            if name == self.default.name {
                return Some((self.default.clone(), None));
            }
            let catalog = self.catalog.as_ref()?;
            if catalog.is_loading(name) {
                return None;
            }
            let guard = catalog.connect(name)?;
            Some((guard.database().clone(), Some(guard)))
        };
        if let Some(name) = explicit {
            let role = login.strip_suffix(name).and_then(|r| r.strip_suffix('@')).unwrap_or(login);
            let (database, guard) = attach(name)?;
            return Some((role.to_string(), database, guard));
        }
        if let Some((role, name)) = login.rsplit_once('@')
            && !role.is_empty()
            && let Some((database, guard)) = attach(name)
        {
            return Some((role.to_string(), database, guard));
        }
        Some((login.to_string(), self.default.clone(), None))
    }
}

impl From<rclite::Arc<crate::core::database::Database>> for Served {
    fn from(default: rclite::Arc<crate::core::database::Database>) -> Served {
        Served { default, catalog: None }
    }
}

/// A login that succeeded: the database the connection now works on, and
/// who it is there.
pub struct LoggedIn {
    pub database: rclite::Arc<crate::core::database::Database>,
    pub role: String,
    /// A superuser of `database`.
    pub superuser: bool,
    /// May administer the process, not only `database`: a superuser of the
    /// default database, as the tenancy policy also says (strict tenant mode:
    /// of the operator's database). What is process-wide on these ports
    /// (the Redis port's `CONFIG SET`, …) needs this.
    pub process_admin: bool,
    /// Kept while the connection lives.
    pub session: Attached,
}

/// A connection's hold on its database: attached, so that it is not dropped
/// under it, and one of its connections (`core::tenant_limits`).
#[derive(Default)]
pub struct Attached {
    /// Out of the list before the database counts it as gone.
    _listed: Option<Listed>,
    _session: Option<crate::core::database::catalog::SessionGuard>,
    _place: crate::core::tenant_limits::Place,
}

impl std::fmt::Debug for LoggedIn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LoggedIn")
            .field("database", &self.database.name)
            .field("role", &self.role)
            .field("superuser", &self.superuser)
            .field("process_admin", &self.process_admin)
            .finish()
    }
}

/// The database a login names, whether or not there is one: what
/// [`Served::resolve`] looks for.
fn named_database<'a>(login: &'a str, explicit: Option<&'a str>) -> Option<&'a str> {
    explicit.or_else(|| login.rsplit_once('@').filter(|(role, _)| !role.is_empty()).map(|(_, name)| name))
}

/// Checks a login against the roles of the database it names (see
/// [`Served::resolve`]), the ones the PostgreSQL port authenticates, then
/// asks the tenancy policy to admit the session on `protocol` in that
/// database. A database that does not exist fails as a wrong password does:
/// one answer, after the same work, so a client cannot learn which databases
/// and roles a server holds. The role lookup runs SQL through the engine, so
/// it is sent to `main` (the server's runtime) rather than run on the
/// caller's I/O thread.
pub async fn login(
    served: &Served,
    main: &tokio::runtime::Handle,
    login: &str,
    password: &str,
    protocol: &'static str,
    explicit: Option<&str>,
) -> Result<LoggedIn, LoginError> {
    // A database that is not there is looked for in the default one, and
    // whatever role that finds is not taken.
    let resolved = served.resolve(login, explicit);
    let exists = resolved.is_some();
    let (role_name, database, session) = resolved.unwrap_or_else(|| (login.to_string(), served.default.clone(), None));
    let (db, name) = (database.clone(), role_name.clone());
    let role = main
        .spawn(async move { crate::auth::lookup_role(&db, &name).await })
        .await
        .ok()
        .flatten()
        .filter(|_| exists);
    // Before anything is refused, so that every refusal has paid for it.
    let verifier = role.as_ref().and_then(|r| r.verifier.clone());
    let named = named_database(login, explicit).unwrap_or(&served.default.name);
    let proven = crate::auth::check_password(main, named, verifier, &role_name, password).await;
    let superuser = match role {
        Some(role) if proven && role.can_login => role.is_superuser,
        _ => return Err(LoginError::Denied),
    };
    // Its CONNECT on the database and its VALID UNTIL, as the PostgreSQL port
    // asks them; the catalogue is read on `main`, as the role was. (Its
    // CONNECTION LIMIT counts no connection of these ports.)
    let (db, name) = (database.clone(), role_name.clone());
    let may = main.spawn(async move { crate::auth::role_may_connect(&db, &name, superuser, true).await }).await;
    match may {
        Ok(Ok(_)) => {}
        Ok(Err((code, message))) if code != "28P01" => return Err(LoginError::NotAdmitted(message)),
        _ => return Err(LoginError::Denied),
    }
    let ctx = crate::core::policy_hooks::SessionContext { role: &role_name, database: &database.name, protocol, superuser };
    // Admitted, as one of the database's connections, as the PostgreSQL port
    // admits it. What these ports run has no statement timeout to bound.
    let port = crate::core::tenant_limits::Port { name: protocol, takes: crate::core::tenant_limits::unnumbered() };
    let opened = crate::core::tenant_limits::open(&database, &role_name, protocol, superuser, Some(port))
        .map_err(|refused| LoginError::NotAdmitted(refused.message))?;
    logged_in();
    let process_admin = superuser
        && rclite::Arc::ptr_eq(&database, &served.default)
        && crate::core::policy_hooks::tenancy().is_process_admin(&ctx);
    let listed = session.as_ref().and_then(|_| Listed::new(database.id));
    let session = Attached { _listed: listed, _session: session, _place: opened.place };
    Ok(LoggedIn { database, role: role_name, superuser, process_admin, session })
}

/// Per-database state of a port (a broker protocol's consumer groups, its
/// retained messages, …), made the first time a connection logs in to that
/// database and kept while one uses it. Held weakly: a database nobody is
/// connected to through this port holds nothing here, so a dropped
/// database's files are not kept open by it.
pub struct PerDatabase<T> {
    map: parking_lot::Mutex<std::collections::HashMap<String, std::sync::Weak<T>>>,
}

impl<T> Default for PerDatabase<T> {
    fn default() -> Self {
        PerDatabase { map: parking_lot::Mutex::new(std::collections::HashMap::new()) }
    }
}

impl<T> PerDatabase<T> {
    /// The state of `database`, made by `make` when there is none, or when
    /// what there is belongs to an earlier database of the same name
    /// (`same` says whether it is this one).
    pub fn get_or_make<E>(
        &self,
        name: &str,
        same: impl Fn(&T) -> bool,
        make: impl FnOnce() -> Result<T, E>,
    ) -> Result<std::sync::Arc<T>, E> {
        let mut map = self.map.lock();
        if let Some(t) = map.get(name).and_then(|w| w.upgrade()).filter(|t| same(t)) {
            return Ok(t);
        }
        map.retain(|_, w| w.strong_count() > 0);
        let t = std::sync::Arc::new(make()?);
        map.insert(name.to_string(), std::sync::Arc::downgrade(&t));
        Ok(t)
    }

    /// Every state still in use.
    pub fn live(&self) -> Vec<std::sync::Arc<T>> {
        self.map.lock().values().filter_map(|w| w.upgrade()).collect()
    }
}

/// A served catalogue for the ports' tests: the default database
/// (`postgres`) with the superuser `root` (password `rootpw`), and `acme`,
/// which starts with a copy of every default role (so `root@acme` is a
/// superuser of `acme` and of nothing else) plus `clerk` (`clerkpw`), a
/// plain role of `acme` only.
#[cfg(test)]
pub(crate) async fn test_served() -> Served {
    test_served_in(None).await
}

/// [`test_served`], its databases in the directory `root`.
#[cfg(test)]
pub(crate) async fn test_served_in(root: Option<&str>) -> Served {
    use crate::core::database::catalog::DatabaseCatalog;
    use crate::core::rql::{executor, lexer_s1::recognize_query_purpose};
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(10_000);
    let catalog = DatabaseCatalog::open(root, crate::core::database::DEFAULT_DATABASE_NAME).await.expect("a catalogue");
    let default = catalog.get(catalog.default_name()).expect("the default database");
    crate::auth::ensure_role_catalogue(&default, "root", Some("rootpw"), crate::auth::AuthMethod::ScramSha256)
        .await
        .expect("the default roles");
    let acme = catalog.create("acme").await.expect("acme");
    let clerk = crate::auth::Role {
        name: "clerk".into(),
        verifier: Some(crate::auth::build_scram_verifier("clerkpw")),
        can_login: true,
        is_superuser: false,
    };
    let sql = clerk.insert_statement();
    let purpose = recognize_query_purpose(&sql).expect("the insert parses");
    let response = executor::execute_as(crate::core::mvcc::owner::OwnerKind::Auth, purpose, acme.clone()).await;
    assert_ne!(response.first(), Some(&3), "clerk: {}", String::from_utf8_lossy(&response[1..]));
    Served::new(default, Some(catalog))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::password_matches;

    /// The quickest of several runs: what the call costs with nothing else
    /// in its way.
    fn cost(verifier: Option<&crate::auth::Verifier>) -> std::time::Duration {
        (0..15)
            .map(|_| {
                let at = std::time::Instant::now();
                assert!(!password_matches(verifier, "u", "wrong"));
                at.elapsed()
            })
            .min()
            .unwrap()
    }

    /// A refusal for a role that is not there came back in a quarter of the
    /// time a wrong password took.
    #[test]
    fn a_missing_role_costs_what_a_wrong_password_does() {
        let real = crate::auth::build_scram_verifier("right");
        let (missing, wrong) = (cost(None), cost(Some(&real)));
        assert!(missing * 2 > wrong, "missing role {missing:?}, wrong password {wrong:?}");
        assert!(!password_matches(None, "u", ""), "no role has the empty password");
    }

    /// What a login clears is the running connection's, and nothing else's.
    #[tokio::test]
    async fn a_connection_is_an_arrival_until_it_logs_in() {
        logged_in();
        let waiting = || ARRIVAL.with(|a| a.borrow().is_some());
        let connection = arriving("127.0.0.1:1", "test", async {
            assert!(waiting());
            logged_in();
            assert!(!waiting());
            7
        });
        assert_eq!(connection.expect("this machine may have many").await, 7);
    }

    /// A forced `DROP DATABASE` ends the connections logged in to that
    /// database, and gives back what they hold of it.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_dropped_databases_connections_are_ended() {
        let served = test_served().await;
        let catalog = served.catalog.clone().unwrap();
        let connection = |user: &'static str, password: &'static str| {
            let (served, main) = (served.clone(), tokio::runtime::Handle::current());
            let connection = arriving("127.0.0.1:1", "test", async move {
                let mut session = Attached::default();
                let ended = until_ended(async {
                    session = login(&served, &main, user, password, "test", None).await.expect(user).session;
                    // As one that waits for its client's next command.
                    std::future::pending::<()>().await
                });
                let ended = ended.await;
                assert!(session._session.is_some() || user == "root", "attached until it has cleaned up");
                ended
            });
            tokio::spawn(connection.expect("this machine may have many"))
        };
        let (one, two, other) = (connection("clerk@acme", "clerkpw"), connection("clerk@acme", "clerkpw"), connection("root", "rootpw"));
        for _ in 0..500 {
            if catalog.sessions_of("acme") == 2 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(catalog.sessions_of("acme"), 2);
        catalog.drop_database_force("acme", &served.default.name).await.unwrap();
        for ended in [one, two] {
            assert_eq!(ended.await.unwrap(), None, "ended by the server");
        }
        assert!(!other.is_finished(), "another database's goes on");
        other.abort();
    }

    /// The turn a login waits for is the name's it gave, found or not.
    #[test]
    fn a_login_names_its_database_whether_or_not_there_is_one() {
        assert_eq!(named_database("clerk@nosuch", None), Some("nosuch"));
        assert_eq!(named_database("a@b@acme", None), Some("acme"));
        assert_eq!(named_database("clerk@acme", Some("shop")), Some("shop"));
        assert_eq!(named_database("clerk", None), None);
        assert_eq!(named_database("@acme", None), None);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn every_failed_login_is_denied_alike() {
        let served = test_served().await;
        let main = tokio::runtime::Handle::current();
        for (user, password, explicit) in [
            ("clerk@acme", "wrong", None),
            ("nobody@acme", "clerkpw", None),
            ("clerk@nosuch", "clerkpw", None),
            // `root` is a role of the default database, which stands in for
            // the missing one: it must not let this in.
            ("root", "rootpw", Some("nosuch")),
        ] {
            let got = login(&served, &main, user, password, "test", explicit).await;
            assert_eq!(got.err(), Some(LoginError::Denied), "{user} {explicit:?}");
        }
        assert!(login(&served, &main, "clerk@acme", "clerkpw", "test", None).await.is_ok());
        assert!(login(&served, &main, "root", "rootpw", "test", Some("acme")).await.is_ok());
    }

    /// A role past its `VALID UNTIL`, and one without CONNECT, log in to
    /// these ports as little as to the PostgreSQL port; a superuser is held
    /// to neither.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_expired_role_and_one_without_connect_are_refused() {
        use crate::core::rql::privileges::{AclRow, DATABASE_KEY, NOCONNECT, put, set_role_attr};
        let served = test_served().await;
        let main = tokio::runtime::Handle::current();
        let acme = served.catalog.as_ref().unwrap().get("acme").expect("acme");
        let row = |grantee: &str, privilege: &str| AclRow {
            relation: DATABASE_KEY.to_string(),
            grantee: grantee.to_string(),
            privilege: privilege.to_string(),
            grantor: "root".to_string(),
            grantable: false,
        };
        let get_in = |user: &'static str, password: &'static str| {
            let (served, main) = (served.clone(), main.clone());
            async move { login(&served, &main, user, password, "test", None).await.err() }
        };

        // As `VALID UNTIL` keeps it: in microseconds.
        for (until, refused) in [("4102444800000000", None), ("1577836800000000", Some(LoginError::Denied))] {
            for role in ["clerk", "root"] {
                set_role_attr(&acme, role, "VALID UNTIL", Some(until.to_string()), None).await.unwrap();
            }
            assert_eq!(get_in("clerk@acme", "clerkpw").await, refused, "{until}");
            assert_eq!(get_in("root@acme", "rootpw").await, None, "{until}");
        }
        set_role_attr(&acme, "clerk", "VALID UNTIL", None, None).await.unwrap();
        assert_eq!(get_in("clerk@acme", "clerkpw").await, None);

        put(&acme, &row("public", NOCONNECT), None).await.unwrap();
        let e = get_in("clerk@acme", "clerkpw").await;
        assert!(matches!(&e, Some(LoginError::NotAdmitted(m)) if m.contains("does not have CONNECT privilege")), "{e:?}");
        assert_eq!(get_in("clerk@acme", "wrong").await, Some(LoginError::Denied));
        assert_eq!(get_in("root@acme", "rootpw").await, None);
        put(&acme, &row("clerk", "CONNECT"), None).await.unwrap();
        assert_eq!(get_in("clerk@acme", "clerkpw").await, None);
    }
}
