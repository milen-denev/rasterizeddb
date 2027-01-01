//! A pgwire session for a client that another protocol front end (MySQL,
//! SQL Server) has already authenticated, and the in-process client
//! ([`PgBridge`]) that front end drives it with.
//!
//! The front end speaks its own protocol to its client and the PostgreSQL
//! protocol to this session, over an in-memory pipe. Everything a session
//! is — transaction blocks and their rollback when the connection goes,
//! savepoints, isolation levels, prepared statements and their describe,
//! cancellation, idle timeouts, the privilege gates, routing by database —
//! is the one pgwire already runs, rather than a second copy of it per
//! protocol. What a front end owns is its wire format, its dialect, and its
//! authentication handshake; the [`Principal`] it proved is handed in here.
//!
//! The pipe costs a copy of each message each way, which is small next to
//! running the statement, and buys a session whose behaviour cannot drift
//! from PostgreSQL's.

// Built for the gateway's virtual sessions too (sharding), which use only
// the bridge's core; the MySQL/TDS helpers are theirs.
#![cfg_attr(not(any(feature = "mysql_wire", feature = "mssql_wire")), allow(dead_code))]

use super::*;
use crate::core::cancel::{CancelReason, StatementCancel};
use crate::core::tenant_limits;

/// Who a front end authenticated: the session's principal.
#[derive(Clone, Debug)]
pub(crate) struct ProxiedLogin {
    pub(crate) user: String,
    pub(crate) superuser: bool,
    /// Whether the name was proven with a credential. False under `trust`,
    /// as for a pgwire `trust` login: see [`Principal`].
    pub(crate) authenticated: bool,
    /// The database the login was checked against: a session in any other
    /// is checked again there ([`login_for`]), since a role of the same name
    /// in another database is another account.
    pub(crate) database: String,
    /// The role's verifier as stored when it logged in (`Verifier::to_stored`),
    /// for an authenticated login: the credential it proved. Another
    /// database admits the login only where its role holds this same one.
    pub(crate) verifier: Option<String>,
    /// The bootstrap role a `trust` login is checked with
    /// (`auth::trust_login`) in another database.
    pub(crate) bootstrap_user: Option<String>,
    /// On a front-end node ([`upstream`]), the password the client proved,
    /// which the bridge logs in to the gateway with. Never logged.
    pub(crate) upstream_password: Option<Secret>,
}

/// A password held only to pass on: its `Debug` says nothing of it.
#[derive(Clone)]
pub(crate) struct Secret(pub(crate) String);

impl std::fmt::Debug for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("<redacted>")
    }
}

/// The gateway a front-end node sends its MySQL and SQL Server sessions to
/// (sharding-plan.md B4.7, `--frontend-upstream`), or `None` for a server
/// that runs them itself.
static UPSTREAM: std::sync::OnceLock<String> = std::sync::OnceLock::new();

/// Makes this server a front-end node for the cluster behind `gateway`
/// (`host:port` of its PostgreSQL listener). Once, at start.
pub(crate) fn set_upstream(gateway: String) -> Result<(), String> {
    UPSTREAM.set(gateway).map_err(|_| "the front-end upstream is already set".to_string())
}

/// [`set_upstream`]'s gateway, when this is a front-end node.
pub(crate) fn upstream() -> Option<&'static str> {
    UPSTREAM.get().map(String::as_str)
}

/// A connection that has not logged in yet, counted apart from the ones
/// that have. Dropped when it logs in, or when it ends without.
pub(crate) struct LoggingIn(StdArc<std::sync::atomic::AtomicUsize>);

impl LoggingIn {
    /// Counts the connection; with it, how many were logging in before it.
    pub(crate) fn enter(count: &StdArc<std::sync::atomic::AtomicUsize>) -> (Self, usize) {
        let before = count.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        (LoggingIn(count.clone()), before)
    }
}

impl Drop for LoggingIn {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}

/// Whether a front end's listener takes no more connections: `active` are
/// open, `logging_in` of them not logged in yet. With `apart` (a tenancy
/// policy is installed) sockets that never log in do not use up the places
/// of customers who did, and are held to a number of their own that is not
/// `max`, which a few addresses would fill. Whether one that logs in has a
/// place is then said when it is known whose it is ([`node_is_full`],
/// `tenant_limits::open`): the last ones are not everybody's.
pub(crate) fn listener_is_full(active: usize, logging_in: usize, max: usize, apart: bool) -> bool {
    if apart { logging_in >= max.max(crate::core::arrivals::ALL) } else { active >= max }
}

/// Whether a front end's listener under a tenancy policy has no place for a
/// connection that has logged in, one of the `active`, where nobody else
/// says so: on a front-end node, whose sessions open behind its gateway.
pub(crate) fn node_is_full(active: usize, logging_in: usize, max: usize) -> bool {
    upstream().is_some() && crate::core::policy_hooks::installed() && active.saturating_sub(logging_in) > max
}

/// Cancels the statement of the session `(pid, key)` a bridge runs: here,
/// or on a front-end node by a CancelRequest to its gateway.
pub(crate) fn cancel(pid: i32, key: i32) {
    match upstream() {
        None => {
            crate::core::cancel::cancel_request(pid, key);
        }
        Some(gateway) => {
            // What the front end itself runs of it ends here.
            let here = remotes().lock().get(&(pid, key)).copied();
            if let Some((pid, key)) = here {
                crate::core::cancel::cancel_request(pid, key);
            }
            let gateway = gateway.to_string();
            tokio::spawn(async move {
                if let Ok(mut s) = tokio::net::TcpStream::connect(&gateway).await {
                    let mut m = 16i32.to_be_bytes().to_vec();
                    m.extend_from_slice(&80877102i32.to_be_bytes());
                    m.extend_from_slice(&pid.to_be_bytes());
                    m.extend_from_slice(&key.to_be_bytes());
                    let _ = s.write_all(&m).await;
                }
            });
        }
    }
}

/// One client connection of a front end, over all the sessions it has open:
/// `pg_terminate_backend`, `KILL` or `DROP DATABASE … FORCE` of any of them
/// ends the connection. What it runs stops, no session is opened for it any
/// more, and the front end closes it.
#[derive(Default)]
pub(crate) struct ClientEnd {
    ended: std::sync::atomic::AtomicBool,
    told: tokio::sync::Notify,
    sessions: parking_lot::Mutex<Vec<std::sync::Weak<crate::core::cancel::SessionCancel>>>,
}

/// How long an ended connection has to say so to its client and give back
/// what it holds, before it is cut: a client that does not read would keep it.
/// Well within the five seconds `DROP DATABASE … FORCE` waits for it.
pub(crate) const ENDING: std::time::Duration = std::time::Duration::from_secs(2);

impl ClientEnd {
    /// Ends the connection, and with it its sessions.
    pub(crate) fn end(&self) {
        if self.ended.swap(true, std::sync::atomic::Ordering::AcqRel) {
            return;
        }
        let sessions = std::mem::take(&mut *self.sessions.lock());
        for session in sessions.iter().filter_map(|s| s.upgrade()) {
            session.terminate();
        }
        self.told.notify_waiters();
    }

    pub(crate) fn is_ended(&self) -> bool {
        self.ended.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Until the connection is ended.
    pub(crate) async fn wait(&self) {
        loop {
            // Before the flag is read: an end between the two wakes it.
            let told = self.told.notified();
            if self.is_ended() {
                return;
            }
            told.await;
        }
    }

    /// Until the connection was ended [`ENDING`] ago.
    pub(crate) async fn overdue(&self) {
        self.wait().await;
        tokio::time::sleep(ENDING).await;
    }

    /// `session` is one of the connection's: each ends with the other.
    fn holds(self: &StdArc<Self>, session: &StdArc<crate::core::cancel::SessionCancel>) {
        {
            let mut sessions = self.sessions.lock();
            sessions.retain(|s| s.strong_count() > 0);
            sessions.push(StdArc::downgrade(session));
        }
        let end = StdArc::downgrade(self);
        session.when_terminated(Box::new(move || {
            if let Some(end) = end.upgrade() {
                end.end();
            }
        }));
        // Ended before it was in the list.
        if self.is_ended() {
            session.terminate();
        }
    }
}

/// The message of an ended connection's error (57P01), as PostgreSQL's.
pub(crate) const ENDED: &str = "terminating connection due to administrator command";

/// Whether the session `me` may see, cancel and end one of `user` in
/// `database`, as `pg_terminate_backend` decides it: in its own database its
/// role's, or a superuser every one; in another the server's administrator
/// alone.
pub(crate) fn reaches(me: &crate::core::policy_hooks::SessionContext<'_>, user: &str, database: &str) -> bool {
    if me.database == database {
        me.superuser || me.role == user
    } else {
        crate::core::policy_hooks::tenancy().is_process_admin(me)
    }
}

/// The sessions a front-end node holds on its gateway, `(pid, key)` there to
/// `(pid, key)` here ([`Remote`]).
fn remotes() -> &'static parking_lot::Mutex<HashMap<(i32, i32), (i32, i32)>> {
    static REMOTES: std::sync::OnceLock<parking_lot::Mutex<HashMap<(i32, i32), (i32, i32)>>> = std::sync::OnceLock::new();
    REMOTES.get_or_init(Default::default)
}

/// A front-end node's own cancel target for a session on its gateway: the
/// procedures and batches run here, one statement at a time over there.
struct Remote {
    there: (i32, i32),
    /// The port the client came to (`mysql`, `tds`).
    port: Option<&'static str>,
    registration: crate::core::cancel::CancelRegistration,
}

impl Remote {
    fn new(there: (i32, i32), user: &str, database: &str, port: Option<&'static str>) -> Self {
        let mut key = [0u8; 4];
        crate::auth::fill_random(&mut key);
        let registration = crate::core::cancel::register_session(key);
        {
            let mut a = registration.session.activity.lock().unwrap_or_else(|e| e.into_inner());
            a.user = user.to_string();
            a.database = database.to_string();
            a.state = "idle";
            a.protocol = port.unwrap_or("proxied");
        }
        remotes().lock().insert(there, (registration.pid, registration.key));
        Remote { there, port, registration }
    }
}

impl Drop for Remote {
    fn drop(&mut self) {
        remotes().lock().remove(&self.there);
    }
}

/// A bridge's transport: the in-process session's pipe, or a front-end
/// node's connection to its gateway.
enum BridgeIo {
    Pipe(tokio::io::DuplexStream),
    Tcp(tokio::net::TcpStream),
}

impl BridgeIo {
    async fn write_all(&mut self, b: &[u8]) -> io::Result<()> {
        match self {
            BridgeIo::Pipe(p) => p.write_all(b).await,
            BridgeIo::Tcp(t) => t.write_all(b).await,
        }
    }

    async fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
        match self {
            BridgeIo::Pipe(p) => p.read(b).await,
            BridgeIo::Tcp(t) => t.read(b).await,
        }
    }

    async fn shutdown(&mut self) -> io::Result<()> {
        match self {
            BridgeIo::Pipe(p) => p.shutdown().await,
            BridgeIo::Tcp(t) => t.shutdown().await,
        }
    }
}

/// `login`, as it stands in database `name` (`database`): the same login
/// when it is the one it logged in to; otherwise checked again against that
/// database's roles, with that role's attributes (its `superuser`, not the
/// first database's). An authenticated login needs the role there to hold
/// the very credential it proved, which a role copied by `CREATE DATABASE`
/// does; a `trust` login is what `auth::trust_login` makes it there. Refused
/// otherwise: MySQL's `USE` and SQL Server's `USE` used to carry a login
/// into any database, as whatever role held its name there.
pub(crate) async fn login_for(database: &Arc<Database>, name: &str, login: &ProxiedLogin) -> Result<ProxiedLogin, String> {
    // A front-end node holds no roles: the gateway checks the login in the
    // database it names when the session opens there.
    if upstream().is_some() {
        return Ok(ProxiedLogin { database: name.to_string(), ..login.clone() });
    }
    if login.database == name {
        return Ok(login.clone());
    }
    let superuser = if login.authenticated {
        let role = crate::auth::lookup_role(database, &login.user).await;
        let same_credential = role.as_ref().is_some_and(|r| {
            r.can_login && login.verifier.is_some() && r.verifier.as_ref().map(|v| v.to_stored()) == login.verifier
        });
        if !same_credential {
            return Err(format!(
                "role \"{}\" cannot use database \"{name}\" without logging in to it: its account there is not \
                 the one this connection proved; connect to \"{name}\" instead",
                login.user
            ));
        }
        role.is_some_and(|r| r.is_superuser)
    } else {
        crate::auth::trust_login(database, &login.user, login.bootstrap_user.as_deref()).await?
    };
    Ok(ProxiedLogin { superuser, database: name.to_string(), ..login.clone() })
}

/// A watch on a front end's client socket, for a statement to notice the
/// client has gone (see [`PeerWatch`]). Best-effort: `None` when the
/// descriptor cannot be duplicated.
#[cfg(unix)]
pub(crate) fn peer_watch_of(fd: std::os::fd::BorrowedFd<'_>) -> Option<StdArc<PeerWatch>> {
    fd.try_clone_to_owned()
        .ok()
        .map(|copy| StdArc::new(PeerWatch::new(copy)))
}

/// The same on Windows, where a socket is no file descriptor.
#[cfg(not(unix))]
pub(crate) fn peer_watch_of(socket: std::os::windows::io::BorrowedSocket<'_>) -> Option<StdArc<PeerWatch>> {
    let copy = std::net::TcpStream::from(socket.try_clone_to_owned().ok()?);
    copy.set_nonblocking(true).ok()?;
    Some(StdArc::new(PeerWatch::new(copy)))
}

/// `cte::RECURSION_PARAMETER` of the sessions of a front end's `port`, until
/// one asks for another: SQL Server's `MAXRECURSION` of 100, which counts
/// from 0, and MySQL's `cte_max_recursion_depth` of 1000, which counts from
/// 1. None for a PostgreSQL client's.
pub(crate) fn recursion_default(port: Option<&str>) -> Option<u32> {
    match port {
        Some("tds") => Some(101),
        Some("mysql") => Some(1000),
        _ => None,
    }
}

/// Runs the session on the server end of the pipe until the client end is
/// closed or the session ends itself (an idle timeout, shutdown).
#[allow(clippy::too_many_arguments)]
async fn serve_proxied<S>(
    catalog: Arc<DatabaseCatalog>,
    guard: crate::core::database::catalog::SessionGuard,
    login: ProxiedLogin,
    limits: ConnectionLimits,
    stream: S,
    parameters: HashMap<String, String>,
    // The front end's, for a MySQL or SQL Server client's own session;
    // `None` for a gateway's.
    port: Option<&'static str>,
    told: StdArc<std::sync::OnceLock<SessionTold>>,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // Held for the life of the session: `DROP DATABASE` counts what is
    // still attached before it removes anything.
    let database = guard.database().clone();
    let mut stream = stream;
    let watch = PEER_WATCH.try_with(|w| w.clone()).ok().flatten();
    let mut conn = wire_out::WireStream::new(&mut stream, watch);

    // As `authenticate_and_serve` admits a pgwire login: the role's VALID
    // UNTIL and CONNECTION LIMIT (R2), then the tenancy policy (T7). Missing
    // here, a MySQL or TDS login skipped both.
    let _role_slot = match crate::auth::admit_role_login(&database, &login.user, login.superuser, login.authenticated).await {
        Ok(slot) => slot,
        Err((code, message)) => {
            send_fatal_error_response(&mut conn, code, &message).await?;
            return Ok(());
        }
    };
    // The database's own limits (T7). A gateway's session has its place
    // from the shard's side of the link (`core::shard::rshard`), which keeps
    // sessions between two clients.
    let opened = if let Some(name) = port {
        let port = tenant_limits::Port { name, takes: limits.max_connections };
        tenant_limits::open(&database, &login.user, "proxied", login.superuser, Some(port))
    } else {
        tenant_limits::admit(&database, &login.user, "proxied", login.superuser)
    };
    // Its place is given back when the session ends.
    let _opened = match opened {
        Ok(opened) => opened,
        Err(refused) => {
            send_fatal_error_response(&mut conn, refused.code, &refused.message).await?;
            return Ok(());
        }
    };
    let mut key = [0u8; 4];
    crate::auth::fill_random(&mut key);
    let registration = crate::core::cancel::register_session(key);
    {
        let mut a = registration.session.activity.lock().unwrap_or_else(|e| e.into_inner());
        a.user = login.user.clone();
        a.database = database.name.clone();
        a.application_name = parameters.get("application_name").cloned().unwrap_or_default();
        a.state = "idle";
        a.protocol = port.unwrap_or("proxied");
    }
    // `authenticate` sends AuthenticationOk for a pgwire client; the front
    // end reads the same sequence, so the bridge's startup has one shape.
    send_auth_ok(&mut conn).await?;
    let parameters = with_role_settings(&database, &login.user, &parameters).await.into_owned();
    let mut login_settings = startup_login_settings(&parameters);
    login_settings.recursion_levels = recursion_default(port).or(login_settings.recursion_levels);
    let startup = (
        startup_statement_timeout(&parameters),
        startup_lock_timeout(&parameters),
        startup_shape_change(&parameters),
        startup_statement_memory(&parameters),
        startup_zone(&parameters).ok().flatten(),
        login_settings,
    );
    // A gateway that knows of them asks for the session's reports.
    #[cfg(feature = "sharding")]
    if port.is_none() && parameters.get(rasterizeddb_router::rshard::REPORT_STATE).is_some_and(|v| v == "1") {
        registration.session.ask_reports();
    }
    // Before the front end hears that the session is open.
    let _ = told.set(SessionTold { cancel: registration.session.clone(), limit_ms: startup.0 });
    send_startup_responses(&mut conn, registration.pid, registration.key).await?;
    let principal = Principal {
        name: login.user,
        superuser: login.superuser,
        authenticated: login.authenticated,
    };
    // A gateway's session is a PostgreSQL client's, unless it says otherwise:
    // here when it runs another shard's session's part of a statement
    // (`rshard::reads_as`), later when a front-end node opened it
    // (`PgBridge::tell_the_cluster`).
    let front_end = port.is_some() || parameters.get(crate::core::statement_clock::FRONT_END_PARAMETER).is_some_and(|v| v == "on");
    // The one kind of session that takes a front end's catalogue statements
    // (`SYSTEM_STATEMENT_TAG`).
    let viewer = crate::core::cancel::Viewer { user: principal.name.clone(), superuser: principal.superuser };
    let result = crate::core::cancel::VIEWER
        .scope(viewer, PROXIED_SESSION
        .scope(
            (),
            SESSION_CANCEL.scope(
            registration.session.clone(),
            crate::core::statement_clock::session(front_end, crate::core::session_zone::connection(run_message_loop(
                catalog,
                &database,
                AuthConfig::default(),
                principal,
                limits,
                &mut conn,
                startup,
                registration.pid,
            ))),
            ),
        ))
        .await;
    let _ = conn.flush().await;
    drop(guard);
    result
}

fn ends_in(ms: u64) -> Option<std::time::Instant> {
    (ms > 0).then(|| std::time::Instant::now() + std::time::Duration::from_millis(ms))
}

fn sooner(a: Option<std::time::Instant>, b: Option<std::time::Instant>) -> Option<std::time::Instant> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// What a session tells the bridge that opened it, for the statements' text
/// the front end reads itself ([`PgBridge::reading`]).
struct SessionTold {
    cancel: StdArc<crate::core::cancel::SessionCancel>,
    /// The `statement_timeout` it starts with.
    limit_ms: Option<u64>,
}

/// What a front end asked for when it opened a session.
pub(crate) struct BridgeOptions {
    pub(crate) login: ProxiedLogin,
    pub(crate) limits: ConnectionLimits,
    pub(crate) watch: Option<StdArc<PeerWatch>>,
    /// StartupMessage parameters (`statement_timeout`, …).
    pub(crate) parameters: HashMap<String, String>,
    /// The front end's own leniency over booleans: MySQL's `SUM(active)`.
    /// See `aggregate::MYSQL_BOOLEAN_AGGREGATES`.
    pub(crate) lenient_booleans: bool,
    /// Text and numbers converted into each other on assignment, as MySQL
    /// and SQL Server convert them (`rql::assignment`). Not a gateway's
    /// sessions, which are PostgreSQL clients'.
    pub(crate) implicit_assignment: bool,
    /// The front end asks for a large message's memory itself, before the
    /// message reaches it (`core::large_memory`): the session does not.
    pub(crate) room_given: bool,
    /// The port the client came to (`mysql`, `tds`); `None` for a gateway's
    /// session.
    pub(crate) port: Option<&'static str>,
    /// The client connection it is a session of; `None` for a gateway's.
    pub(crate) end: Option<StdArc<ClientEnd>>,
}

/// Why a session could not be opened.
#[derive(Debug)]
pub(crate) enum OpenRefused {
    /// No database by that name.
    NoDatabase,
    /// The database is being imported.
    Loading,
    /// The login is not admitted to the database ([`login_for`]).
    Denied(String),
    Io(io::Error),
}

/// The refusal of a login a gateway has passed on, in an
/// [`OpenRefused::Io`]: with the code its client is to have.
#[derive(Debug)]
pub(crate) struct LoginRefused {
    #[cfg_attr(not(feature = "sharding"), allow(dead_code))]
    pub(crate) code: [u8; 5],
    pub(crate) message: String,
}

impl std::fmt::Display for LoginRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for LoginRefused {}

/// One backend message, borrowed from the bridge's read buffer.
pub(crate) struct Frame<'a> {
    pub(crate) tag: u8,
    pub(crate) body: &'a [u8],
}

/// An error or notice's fields.
#[derive(Clone, Debug, Default)]
pub(crate) struct PgNotice {
    pub(crate) severity: String,
    pub(crate) code: String,
    pub(crate) message: String,
    pub(crate) detail: Option<String>,
    pub(crate) hint: Option<String>,
}

impl PgNotice {
    /// An error of the engine's own, with the code its message has.
    fn error(message: String) -> Self {
        let code = sqlstate_for(&message).to_string();
        PgNotice { severity: "ERROR".into(), code, message, ..Default::default() }
    }

    pub(crate) fn parse(body: &[u8]) -> Self {
        let mut out = PgNotice::default();
        let mut p = 0usize;
        while p < body.len() && body[p] != 0 {
            let field = body[p];
            p += 1;
            let end = body[p..]
                .iter()
                .position(|b| *b == 0)
                .map(|e| p + e)
                .unwrap_or(body.len());
            let value = String::from_utf8_lossy(&body[p..end]).into_owned();
            p = end + 1;
            match field {
                b'S' | b'V' if out.severity.is_empty() => out.severity = value,
                b'C' => out.code = value,
                b'M' => out.message = value,
                b'D' => out.detail = Some(value),
                b'H' => out.hint = Some(value),
                _ => {}
            }
        }
        out
    }
}

/// One column of a RowDescription.
#[derive(Clone, Debug)]
#[allow(dead_code)]
pub(crate) struct PgField {
    pub(crate) name: String,
    pub(crate) table_oid: u32,
    pub(crate) column: i16,
    pub(crate) type_oid: u32,
    pub(crate) type_size: i16,
    pub(crate) type_modifier: i32,
}

/// Parses a RowDescription body.
pub(crate) fn parse_row_description(body: &[u8]) -> io::Result<Vec<PgField>> {
    let bad = || io::Error::new(io::ErrorKind::InvalidData, "malformed RowDescription");
    let count = i16::from_be_bytes(body.get(0..2).ok_or_else(bad)?.try_into().unwrap());
    let mut p = 2usize;
    let mut fields = Vec::with_capacity(count.max(0) as usize);
    for _ in 0..count {
        let end = body
            .get(p..)
            .ok_or_else(bad)?
            .iter()
            .position(|b| *b == 0)
            .ok_or_else(bad)?
            + p;
        let name = String::from_utf8_lossy(&body[p..end]).into_owned();
        p = end + 1;
        let fixed = body.get(p..p + 18).ok_or_else(bad)?;
        fields.push(PgField {
            name,
            table_oid: u32::from_be_bytes(fixed[0..4].try_into().unwrap()),
            column: i16::from_be_bytes(fixed[4..6].try_into().unwrap()),
            type_oid: u32::from_be_bytes(fixed[6..10].try_into().unwrap()),
            type_size: i16::from_be_bytes(fixed[10..12].try_into().unwrap()),
            type_modifier: i32::from_be_bytes(fixed[12..16].try_into().unwrap()),
        });
        p += 18;
    }
    Ok(fields)
}

/// The cells of a DataRow body, `None` for NULL.
pub(crate) fn data_row_cells(body: &[u8]) -> io::Result<smallvec::SmallVec<[Option<&[u8]>; 16]>> {
    let bad = || io::Error::new(io::ErrorKind::InvalidData, "malformed DataRow");
    let count = i16::from_be_bytes(body.get(0..2).ok_or_else(bad)?.try_into().unwrap());
    let mut p = 2usize;
    let mut cells = smallvec::SmallVec::with_capacity(count.max(0) as usize);
    for _ in 0..count {
        let len = i32::from_be_bytes(body.get(p..p + 4).ok_or_else(bad)?.try_into().unwrap());
        p += 4;
        if len < 0 {
            cells.push(None);
        } else {
            let end = p + len as usize;
            cells.push(Some(body.get(p..end).ok_or_else(bad)?));
            p = end;
        }
    }
    Ok(cells)
}

/// The room of the rows a front end keeps of an answer (a cursor's, a
/// procedure's) rather than pass on. With none left its caller lets go of
/// them and reads the answer to its end, for the session to go on.
#[derive(Default, Debug)]
pub(crate) struct KeptRows {
    room: crate::core::large_memory::Growth,
    bytes: u64,
}

impl KeptRows {
    /// Before a row of `cells` values that arrived as `body` bytes is kept.
    pub(crate) fn keep(&mut self, body: usize, cells: usize) -> Result<(), PgNotice> {
        self.bytes += (body + (cells + 1) * std::mem::size_of::<Vec<u8>>()) as u64;
        self.room.reach(self.bytes).map_err(PgNotice::error)
    }
}

/// The rows count at the end of a command tag (`INSERT 0 3`, `UPDATE 2`).
pub(crate) fn tag_count(tag: &str) -> Option<u64> {
    let verb = tag.split(' ').next()?;
    match verb {
        "INSERT" | "UPDATE" | "DELETE" | "SELECT" | "MERGE" | "COPY" | "FETCH" | "MOVE" => {
            tag.rsplit(' ').next()?.parse().ok()
        }
        _ => None,
    }
}

/// The client end of an in-process session.
pub(crate) struct PgBridge {
    io: BridgeIo,
    out: Vec<u8>,
    rbuf: Vec<u8>,
    rpos: usize,
    /// The session's cancel target: a front end's own cancel (MySQL's
    /// `KILL QUERY`, a TDS attention) is a `CancelRequest` for it.
    pub(crate) pid: i32,
    pub(crate) key: i32,
    /// The status byte of the last ReadyForQuery: `I` idle, `T` in a block,
    /// `E` in a failed block.
    pub(crate) status: u8,
    /// The database the session is attached to.
    pub(crate) database: Arc<Database>,
    pub(crate) database_name: String,
    /// The login as this database admits it ([`login_for`]): what the front
    /// end's own checks (KILL, SHOW GRANTS) read after a `USE`.
    pub(crate) login: ProxiedLogin,
    /// The client's socket, as the session watches it.
    watch: Option<StdArc<PeerWatch>>,
    told: StdArc<std::sync::OnceLock<SessionTold>>,
    /// The `statement_timeout` the front end set since
    /// ([`Self::limit_statements`]).
    limit_ms: Option<u64>,
    /// What the front end runs as one ([`Self::begin_whole`]).
    whole: Option<StdArc<StatementCancel>>,
    /// When that began.
    whole_began: std::time::Instant,
    /// When all of it must have ended, whatever its statements are given.
    whole_ends: Option<std::time::Instant>,
    /// Why it was stopped: nothing more of it runs.
    stopped: Option<CancelReason>,
    /// When it last asked, and gave its thread to the others.
    looked: std::time::Instant,
    /// The client connection it is a session of.
    end: Option<StdArc<ClientEnd>>,
    /// The start of the text of what runs as one, until `pg_stat_activity`
    /// has it ([`Self::doing`]).
    doing: Option<String>,
    /// On a front-end node: held for the life of the bridge.
    remote: Option<Remote>,
    /// The `cte::RECURSION_PARAMETER` the session is known to have; `None`
    /// when that is not known ([`Self::limit_recursion`]).
    #[cfg_attr(not(any(feature = "mysql_wire", feature = "mssql_wire")), allow(dead_code))]
    recursion_levels: Option<u32>,
}

/// Writes `bytes` to a front end's client. With `limit`, one that reads
/// nothing for that long is given up (`TimedOut`): its connection ends, and
/// what the connection holds with it. One that reads slowly is not.
#[cfg(any(feature = "mysql_wire", feature = "mssql_wire"))]
pub(crate) async fn write_within<S: AsyncWrite + Unpin>(
    stream: &mut S,
    bytes: &[u8],
    limit: Option<std::time::Duration>,
) -> io::Result<()> {
    let Some(limit) = limit else { return stream.write_all(bytes).await };
    let mut at = 0;
    while at < bytes.len() {
        match tokio::time::timeout(limit, stream.write(&bytes[at..])).await {
            Ok(Ok(0)) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(Ok(n)) => at += n,
            Ok(Err(e)) => return Err(e),
            Err(_) => return Err(not_read()),
        }
    }
    Ok(())
}

/// [`write_within`] for what the stream holds back itself (TLS).
#[cfg(any(feature = "mysql_wire", feature = "mssql_wire"))]
pub(crate) async fn flush_within<S: AsyncWrite + Unpin>(stream: &mut S, limit: Option<std::time::Duration>) -> io::Result<()> {
    match limit {
        Some(limit) => tokio::time::timeout(limit, stream.flush()).await.map_err(|_| not_read())?,
        None => stream.flush().await,
    }
}

#[cfg(any(feature = "mysql_wire", feature = "mssql_wire"))]
fn not_read() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "the client does not read its answer")
}

/// How long the front end's own steps go on before they ask again whether
/// they may, and let the other sessions of the thread run.
const LOOK_EVERY: std::time::Duration = std::time::Duration::from_millis(1);

const BRIDGE_PIPE: usize = 256 * 1024;

impl PgBridge {
    /// Opens a session on `database_name` for an authenticated client, and
    /// reads its startup through the first ReadyForQuery.
    pub(crate) async fn open(
        catalog: Arc<DatabaseCatalog>,
        database_name: &str,
        options: BridgeOptions,
    ) -> Result<Self, OpenRefused> {
        if catalog.is_loading(database_name) {
            return Err(OpenRefused::Loading);
        }
        let Some(guard) = catalog.connect(database_name) else {
            return Err(OpenRefused::NoDatabase);
        };
        // An ended connection opens nothing more.
        if options.end.as_ref().is_some_and(|e| e.is_ended()) {
            return Err(OpenRefused::Io(io::Error::new(io::ErrorKind::ConnectionAborted, ENDED)));
        }
        let database = guard.database().clone();
        let BridgeOptions {
            login,
            limits,
            watch,
            parameters,
            lenient_booleans,
            implicit_assignment,
            room_given,
            port,
            end,
        } = options;
        // A front-end node (B4.7): the session runs on the cluster, and this
        // node's database is the copy of its schema the front end reads.
        if let Some(gateway) = upstream() {
            let _ = (limits, parameters, lenient_booleans, implicit_assignment, room_given);
            drop(guard);
            let mut bridge = Self::open_remote(gateway, database, database_name, login, port).await?;
            if let (Some(end), Some(told)) = (&end, bridge.told.get()) {
                end.holds(&told.cancel);
            }
            bridge.end = end;
            bridge.watch = watch;
            return Ok(bridge);
        }
        // A database other than the one the login was checked against
        // checks it again, before any session exists there.
        let login = login_for(&database, database_name, &login).await.map_err(OpenRefused::Denied)?;
        let effective = login.clone();
        let (client, server) = tokio::io::duplex(BRIDGE_PIPE);
        let told = StdArc::new(std::sync::OnceLock::new());
        let (tell, watched) = (told.clone(), watch.clone());
        // Of a named type: whoever embeds this need not look through every layer
        // of a session to know that it is `Send`.
        let session: std::pin::Pin<Box<dyn Future<Output = ()> + Send>> = Box::pin(async move {
            if let Err(e) = serve_proxied(catalog, guard, login, limits, server, parameters, port, tell).await {
                log::debug!("proxied session ended: {e}");
            }
        });
        let session = ROOM_GIVEN.scope(room_given, session);
        let session = crate::core::rql::assignment::IMPLICIT_ASSIGNMENT.scope(implicit_assignment, session);
        if lenient_booleans {
            tokio::spawn(PEER_WATCH.scope(
                watch,
                crate::core::rql::aggregate::MYSQL_BOOLEAN_AGGREGATES.scope((), session),
            ));
        } else {
            tokio::spawn(PEER_WATCH.scope(watch, session));
        }
        let mut bridge = PgBridge {
            io: BridgeIo::Pipe(client),
            out: Vec::with_capacity(1024),
            rbuf: Vec::with_capacity(8 * 1024),
            rpos: 0,
            pid: 0,
            key: 0,
            status: b'I',
            database,
            database_name: database_name.to_string(),
            login: effective,
            watch: watched,
            told: told.clone(),
            limit_ms: None,
            whole: None,
            whole_began: std::time::Instant::now(),
            whole_ends: None,
            stopped: None,
            looked: std::time::Instant::now(),
            end: end.clone(),
            doing: None,
            remote: None,
            recursion_levels: recursion_default(port),
        };
        loop {
            let frame = bridge.next().await.map_err(OpenRefused::Io)?;
            match frame.tag {
                b'K' if frame.body.len() >= 8 => {
                    let pid = i32::from_be_bytes(frame.body[0..4].try_into().unwrap());
                    let key = i32::from_be_bytes(frame.body[4..8].try_into().unwrap());
                    bridge.pid = pid;
                    bridge.key = key;
                    if let (Some(end), Some(told)) = (&end, told.get()) {
                        end.holds(&told.cancel);
                    }
                }
                b'Z' => break,
                b'E' => {
                    let notice = PgNotice::parse(frame.body);
                    // Its own kind, so a front end can answer it with its
                    // protocol's "too many connections", and a gateway's
                    // shard with the code the client is to have.
                    let gateways = port.is_none();
                    let kind = match notice.code.as_str() {
                        "53300" if gateways || crate::core::policy_hooks::installed() => io::ErrorKind::ResourceBusy,
                        "28000" | "28P01" | "42501" if gateways => io::ErrorKind::PermissionDenied,
                        _ => io::ErrorKind::Other,
                    };
                    let refused = match <[u8; 5]>::try_from(notice.code.as_bytes()) {
                        Ok(code) if gateways && kind != io::ErrorKind::Other => io::Error::new(kind, LoginRefused { code, message: notice.message }),
                        _ => io::Error::new(kind, notice.message),
                    };
                    return Err(OpenRefused::Io(refused));
                }
                _ => {}
            }
        }
        Ok(bridge)
    }

    /// What the session has to tell its gateway since the last answer
    /// (`gateway_report`); none for one whose gateway did not ask.
    #[cfg(feature = "sharding")]
    pub(crate) fn take_reports(&self) -> Vec<super::gateway_report::Report> {
        self.told.get().map(|t| t.cancel.take_reports()).unwrap_or_default()
    }

    /// The front end has set the session's `statement_timeout`, or (`None`)
    /// put it back to what the session started with.
    pub(crate) fn limit_statements(&mut self, ms: Option<u64>) {
        self.limit_ms = ms;
    }

    /// Runs `read`, a pass of the front end's own over about `bytes` bytes
    /// of a client's text (its lexer, its translation). A long one runs
    /// under a signal as its statement will: the session's time limit, its
    /// cancel and the client leaving end it (`cancel::text_read`). What ends
    /// a pass by unwinding is the statement's error; the session goes on.
    pub(crate) fn reading<T>(&self, bytes: usize, read: impl FnOnce() -> T) -> Result<T, PgNotice> {
        use crate::core::cancel::{COUNTED_TEXT, STATEMENT_CANCEL};
        use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
        let done = if bytes < COUNTED_TEXT {
            catch_unwind(AssertUnwindSafe(read))
        } else {
            let whole = self.whole.as_ref().and_then(|_| self.told.get()).and_then(|t| t.cancel.whole_ends());
            let signal = self.signal(sooner(self.own_deadline(), whole));
            let _published = self.told.get().map(|t| t.cancel.publish(signal.clone()));
            catch_unwind(AssertUnwindSafe(|| STATEMENT_CANCEL.sync_scope(signal, read)))
        };
        done.or_else(|payload| {
            let Some(message) = crate::core::stack_limit::said(&*payload).map(str::to_string) else {
                resume_unwind(payload)
            };
            Err(PgNotice::error(message))
        })
    }

    /// When a statement that starts now must have ended: the session's own
    /// limit, never past its database's.
    fn own_deadline(&self) -> Option<std::time::Instant> {
        let asked = self.limit_ms.or_else(|| self.told.get().and_then(|t| t.limit_ms));
        bounded_timeout(asked, self.tenant_ms()).and_then(ends_in)
    }

    /// How long a client may leave one write to it waiting: a moment past the
    /// time a statement has, by when what it is sent has to end anyway.
    /// `None` without such a limit.
    #[cfg(any(feature = "mysql_wire", feature = "mssql_wire"))]
    pub(crate) fn longest_write(&self) -> Option<std::time::Duration> {
        let left = self.own_deadline()?.saturating_duration_since(std::time::Instant::now());
        Some(left + 5 * ENDING)
    }

    /// The database's own limit as it is now, which no setting of the
    /// session's lifts.
    fn tenant_ms(&self) -> Option<u64> {
        tenant_timeout_cap(&self.database_name, self.login.superuser)
    }

    /// A signal that ends at `deadline`, and when the client has gone.
    fn signal(&self, deadline: Option<std::time::Instant>) -> StdArc<StatementCancel> {
        let signal = StatementCancel::new(deadline).held_to_limit(!self.login.superuser);
        StdArc::new(match self.watch.clone() {
            Some(watch) => signal.watching(Box::new(move || watch.gone())),
            None => signal,
        })
    }

    /// The front end begins what it runs itself as one: a stored procedure's
    /// call, a batch. Its database's limit covers all of it, the session's
    /// own each statement of it ([`Self::begin_statement`]); a cancel and the
    /// client leaving end it, between two statements as in one. `false`, and
    /// nothing begins, inside another. The front end asks as it goes
    /// ([`Self::step`]) and says when it is over ([`Self::end_whole`]).
    pub(crate) fn begin_whole(&mut self) -> bool {
        if self.whole.is_some() {
            return false;
        }
        self.stopped = None;
        self.looked = std::time::Instant::now();
        self.whole_began = self.looked;
        self.begin_statement();
        true
    }

    /// One statement of a batch begins, a loop or a call counting as one: the
    /// session's own limit is for each.
    pub(crate) fn begin_statement(&mut self) {
        if self.stopped.is_some() {
            return;
        }
        // The database's limit as it is now, from when all of it began.
        let ends = self.tenant_ms().filter(|ms| *ms > 0);
        let ends = ends.and_then(|ms| self.whole_began.checked_add(std::time::Duration::from_millis(ms)));
        let moved = std::mem::replace(&mut self.whole_ends, ends) != ends;
        let deadline = sooner(self.own_deadline(), ends);
        // With no limit to begin again, the signal there is goes on.
        if deadline == ends && !moved && self.whole.is_some() {
            return;
        }
        let signal = self.signal(deadline);
        if let Some(told) = self.told.get() {
            told.cancel.set_whole(Some(signal.clone()));
        }
        self.whole = Some(signal);
    }

    /// The text of what [`Self::begin_whole`] began. `pg_stat_activity` shows
    /// it once that has run a moment: a loop that sends the session nothing
    /// was an idle session there.
    pub(crate) fn doing(&mut self, text: &[u8]) {
        // All of it where what is shown depends on the tables it names
        // (`redact::statement`).
        let most = if crate::core::column_crypto::any() { text.len() } else { 1024 };
        self.doing = Some(String::from_utf8_lossy(&text[..text.len().min(most)]).into_owned());
    }

    /// What [`Self::begin_whole`] began is over.
    pub(crate) fn end_whole(&mut self) {
        if let Some(told) = self.told.get() {
            told.cancel.set_whole(None);
            if self.whole.is_some() {
                told.cancel.became_idle(self.status);
            }
        }
        self.doing = None;
        self.whole = None;
        self.whole_ends = None;
        self.stopped = None;
    }

    /// Goes on with what `old`, the bridge this one replaces, was running
    /// (`USE` in a procedure).
    pub(crate) fn go_on_from(&mut self, old: &mut PgBridge) {
        self.whole = old.whole.take();
        self.whole_began = old.whole_began;
        self.whole_ends = old.whole_ends.take();
        self.stopped = old.stopped.take();
        self.doing = old.doing.take();
        self.looked = old.looked;
        if self.stopped.is_none() && self.whole.is_some() {
            if let Some(told) = self.told.get() {
                told.cancel.set_whole(self.whole.clone());
            }
        }
    }

    /// Why what the front end runs must stop, if it must, as the error to
    /// answer with. Once it is known nothing more of it may run, and what is
    /// still sent (a ROLLBACK, the DROP of a temporary table) puts back what
    /// it had begun: that is no longer a part of it.
    pub(crate) fn over(&mut self) -> Option<PgNotice> {
        // The connection is ended, whether or not something ran as one.
        if self.is_ended() {
            if self.stopped.is_none() {
                self.stopped = Some(CancelReason::UserRequest);
                if let Some(told) = self.told.get() {
                    told.cancel.set_whole(None);
                }
            }
            return Some(PgNotice { severity: "FATAL".into(), code: "57P01".into(), message: ENDED.into(), ..Default::default() });
        }
        if self.stopped.is_none() {
            let reason = self.whole.as_ref()?.tripped()?;
            self.stopped = Some(reason);
            if let Some(told) = self.told.get() {
                told.cancel.set_whole(None);
            }
        }
        self.stopped.map(|reason| PgNotice::error(reason.eval_error().as_str().to_string()))
    }

    /// Whether the client's connection was ended ([`ClientEnd`]).
    pub(crate) fn is_ended(&self) -> bool {
        self.end.as_ref().is_some_and(|e| e.is_ended())
    }

    /// Whether what runs was found stopped ([`Self::over`]).
    pub(crate) fn was_stopped(&self) -> bool {
        self.stopped.is_some()
    }

    /// Whether it is time to ask again ([`Self::look`]): a step costs a clock
    /// read otherwise.
    pub(crate) fn step_due(&self) -> bool {
        self.stopped.is_some()
            || self.is_ended()
            || self.whole.as_ref().is_some_and(|w| w.asked().is_some() || self.looked.elapsed() >= LOOK_EVERY)
    }

    /// [`Self::over`] between two steps, the thread having been given back.
    pub(crate) fn look(&mut self) -> Result<(), PgNotice> {
        self.looked = std::time::Instant::now();
        if let Some(why) = self.over() {
            return Err(why);
        }
        if self.whole.is_some()
            && let Some(text) = self.doing.take()
            && let Some(told) = self.told.get()
        {
            told.cancel.statement_started(&text);
        }
        Ok(())
    }

    /// Between two steps of what the front end runs itself, every turn of a
    /// loop included: the error when it must stop, and now and then the
    /// thread's other tasks get their turn. A loop that sends the session
    /// nothing waits for nothing, and kept its thread otherwise.
    pub(crate) async fn step(&mut self) -> Result<(), PgNotice> {
        if !self.step_due() {
            return Ok(());
        }
        tokio::task::yield_now().await;
        self.look()
    }

    fn message(&mut self, tag: u8, body: impl FnOnce(&mut Vec<u8>)) {
        self.out.push(tag);
        let at = self.out.len();
        self.out.extend_from_slice(&[0, 0, 0, 0]);
        body(&mut self.out);
        let len = (self.out.len() - at) as i32;
        self.out[at..at + 4].copy_from_slice(&len.to_be_bytes());
    }

    fn cstr(out: &mut Vec<u8>, text: &str) {
        out.extend_from_slice(text.as_bytes());
        out.push(0);
    }

    /// Queues a simple Query.
    pub(crate) fn query(&mut self, sql: &str) {
        self.message(b'Q', |out| Self::cstr(out, sql));
    }

    /// Queues a simple Query that is the front end's own statement on its
    /// catalogue (`__rdb_routines`, `__rdb_mysql_on_update`), announced by
    /// [`SYSTEM_STATEMENT_TAG`] so the session's catalogue guard lets it
    /// through. Never for text a client sent: the guard is what keeps a
    /// client off every catalogue.
    pub(crate) fn system_query(&mut self, sql: &str) {
        self.message(SYSTEM_STATEMENT_TAG, |_| {});
        self.query(sql);
    }

    /// Queues a Parse.
    pub(crate) fn parse(&mut self, name: &str, sql: &str, param_oids: &[u32]) {
        self.message(b'P', |out| {
            Self::cstr(out, name);
            Self::cstr(out, sql);
            out.extend_from_slice(&(param_oids.len() as i16).to_be_bytes());
            for oid in param_oids {
                out.extend_from_slice(&oid.to_be_bytes());
            }
        });
    }

    /// Queues a Bind. `params` are `(format, value)`; a format of 1 is binary.
    pub(crate) fn bind(
        &mut self,
        portal: &str,
        statement: &str,
        params: &[(i16, Option<&[u8]>)],
        result_formats: &[i16],
    ) {
        self.message(b'B', |out| {
            Self::cstr(out, portal);
            Self::cstr(out, statement);
            out.extend_from_slice(&(params.len() as i16).to_be_bytes());
            for (format, _) in params {
                out.extend_from_slice(&format.to_be_bytes());
            }
            out.extend_from_slice(&(params.len() as i16).to_be_bytes());
            for (_, value) in params {
                match value {
                    None => out.extend_from_slice(&(-1i32).to_be_bytes()),
                    Some(bytes) => {
                        out.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                        out.extend_from_slice(bytes);
                    }
                }
            }
            out.extend_from_slice(&(result_formats.len() as i16).to_be_bytes());
            for format in result_formats {
                out.extend_from_slice(&format.to_be_bytes());
            }
        });
    }

    /// Queues a Describe of a prepared statement (`S`) or a portal (`P`).
    pub(crate) fn describe(&mut self, kind: u8, name: &str) {
        self.message(b'D', |out| {
            out.push(kind);
            Self::cstr(out, name);
        });
    }

    /// Queues an Execute of a portal, `max_rows` 0 for all.
    pub(crate) fn execute(&mut self, portal: &str, max_rows: i32) {
        self.message(b'E', |out| {
            Self::cstr(out, portal);
            out.extend_from_slice(&max_rows.to_be_bytes());
        });
    }

    /// Queues a Close of a prepared statement (`S`) or a portal (`P`).
    pub(crate) fn close(&mut self, kind: u8, name: &str) {
        self.message(b'C', |out| {
            out.push(kind);
            Self::cstr(out, name);
        });
    }

    /// Queues a Sync.
    pub(crate) fn sync(&mut self) {
        self.message(b'S', |_| {});
    }

    /// Queues frontend messages exactly as a client sent them: a gateway's
    /// virtual session relays its client's bytes (`core::shard::rshard`).
    /// The caller has checked they are whole messages.
    #[cfg(feature = "sharding")]
    pub(crate) fn raw(&mut self, bytes: &[u8]) {
        self.out.extend_from_slice(bytes);
    }

    /// [`Self::raw`] and [`Self::flush`] of bytes the caller is done with: a
    /// large message goes into the pipe from where it is, and is freed before
    /// its statement runs.
    #[cfg(feature = "sharding")]
    pub(crate) async fn raw_owned(&mut self, bytes: Vec<u8>) -> io::Result<()> {
        if bytes.len() < crate::core::large_memory::LARGE {
            self.raw(&bytes);
            return Ok(());
        }
        self.flush().await?;
        self.write_large(&bytes).await
    }

    /// Sends what is queued.
    pub(crate) async fn flush(&mut self) -> io::Result<()> {
        if !self.out.is_empty() {
            if self.out.len() > BRIDGE_PIPE {
                let out = std::mem::take(&mut self.out);
                return self.write_large(&out).await;
            }
            self.io.write_all(&self.out).await?;
            self.out.clear();
            if self.out.capacity() > 64 * 1024 {
                self.out = Vec::with_capacity(1024);
            }
        }
        Ok(())
    }

    /// Writes more than the pipe holds, taking in what the session answers
    /// meanwhile: a batch's first statement may answer more than the pipe
    /// holds while its next is still being written, and each end would wait
    /// for the other to read.
    async fn write_large(&mut self, bytes: &[u8]) -> io::Result<()> {
        async fn both<S: AsyncRead + AsyncWrite>(io: S, bytes: &[u8], got: &mut Vec<u8>) -> io::Result<()> {
            let (mut from, mut to) = tokio::io::split(io);
            let write = to.write_all(bytes);
            tokio::pin!(write);
            loop {
                if got.capacity() - got.len() < 8 * 1024 {
                    got.reserve(64 * 1024);
                }
                tokio::select! {
                    written = &mut write => return written,
                    read = from.read_buf(got) => if read? == 0 {
                        return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "the session ended"));
                    },
                }
            }
        }
        match &mut self.io {
            BridgeIo::Pipe(p) => both(p, bytes, &mut self.rbuf).await,
            BridgeIo::Tcp(t) => both(t, bytes, &mut self.rbuf).await,
        }
    }

    /// Reads the next backend message, flushing what is queued first. A
    /// ReadyForQuery updates [`PgBridge::status`] as it passes.
    pub(crate) async fn next(&mut self) -> io::Result<Frame<'_>> {
        self.fill().await?;
        self.take()
    }

    /// The length of the whole message that has arrived, if one has.
    fn arrived(&self) -> io::Result<Option<usize>> {
        let avail = self.rbuf.len() - self.rpos;
        if avail < 5 {
            return Ok(None);
        }
        let len = i32::from_be_bytes(self.rbuf[self.rpos + 1..self.rpos + 5].try_into().unwrap());
        if len < 4 {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "bad backend frame"));
        }
        let total = 1 + len as usize;
        Ok((avail >= total).then_some(total))
    }

    /// Whether [`Self::take`] has a message and nothing waits to be sent.
    pub(crate) fn ready(&self) -> bool {
        self.out.is_empty() && matches!(self.arrived(), Ok(Some(_)))
    }

    /// The message [`Self::fill`] waited for.
    pub(crate) fn take(&mut self) -> io::Result<Frame<'_>> {
        let Some(total) = self.arrived()? else {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "no backend frame has arrived"));
        };
        let start = self.rpos;
        self.rpos += total;
        let tag = self.rbuf[start];
        if tag == b'Z' && total >= 6 {
            self.status = self.rbuf[start + 5];
            // The transaction is on the cluster; what this process has open
            // is asked of its own sessions.
            if let Some(remote) = &self.remote {
                remote.registration.session.became_idle(self.status);
            }
        }
        // The statement that failed may have been stopped with all it is a
        // part of: known before the front end sends anything to put it back.
        if tag == b'E' {
            let _ = self.over();
        }
        Ok(Frame { tag, body: &self.rbuf[start + 5..start + total] })
    }

    /// Sends what is queued and waits until a whole message has arrived. Not
    /// to be dropped before it is done: what it was reading would be lost.
    pub(crate) async fn fill(&mut self) -> io::Result<()> {
        self.flush().await?;
        // Drop what earlier frames used.
        if self.rpos > 0 && self.rpos == self.rbuf.len() {
            self.rbuf.clear();
            self.rpos = 0;
            if self.rbuf.capacity() > 1024 * 1024 {
                self.rbuf = Vec::with_capacity(8 * 1024);
            }
        } else if self.rpos > 64 * 1024 {
            self.rbuf.drain(..self.rpos);
            self.rpos = 0;
        }
        loop {
            if self.arrived()?.is_some() {
                return Ok(());
            }
            let avail = self.rbuf.len() - self.rpos;
            if avail >= 5 {
                let len = i32::from_be_bytes(self.rbuf[self.rpos + 1..self.rpos + 5].try_into().unwrap());
                self.rbuf.reserve_exact(1 + len as usize - avail);
            }
            let old = self.rbuf.len();
            // What one read can bring, not the whole room: the room is
            // zeroed before the read, and a large frame arrives in many
            // reads, so zeroing all of it each time costs the square of the
            // frame's size.
            let want = (self.rbuf.capacity() - old).clamp(8 * 1024, BRIDGE_PIPE);
            self.rbuf.resize(old + want, 0);
            let n = self.io.read(&mut self.rbuf[old..]).await;
            match n {
                Ok(0) => {
                    self.rbuf.truncate(old);
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "the session ended",
                    ));
                }
                Ok(n) => self.rbuf.truncate(old + n),
                Err(e) => {
                    self.rbuf.truncate(old);
                    return Err(e);
                }
            }
        }
    }

    /// A front-end node's session (B4.7): a PostgreSQL connection to the
    /// gateway, logged in as the client's own role with the password it
    /// proved, so the cluster authenticates and authorizes it as it would
    /// a PostgreSQL client. `database` is this node's copy of the
    /// database's schema, which the front ends translate against; its
    /// rows are on the shards.
    pub(crate) async fn open_remote(
        gateway: &str,
        database: Arc<Database>,
        database_name: &str,
        login: ProxiedLogin,
        port: Option<&'static str>,
    ) -> Result<Self, OpenRefused> {
        let password = login.upstream_password.clone().map(|s| s.0).unwrap_or_default();
        let tcp = tokio::time::timeout(std::time::Duration::from_secs(10), tokio::net::TcpStream::connect(gateway))
            .await
            .map_err(|_| OpenRefused::Denied(format!("the gateway {gateway} did not answer in 10 s")))?
            .map_err(OpenRefused::Io)?;
        let _ = tcp.set_nodelay(true);
        let mut bridge = PgBridge {
            io: BridgeIo::Tcp(tcp),
            out: Vec::with_capacity(1024),
            rbuf: Vec::with_capacity(8 * 1024),
            rpos: 0,
            pid: 0,
            key: 0,
            status: b'I',
            database,
            database_name: database_name.to_string(),
            login: login.clone(),
            watch: None,
            told: Default::default(),
            limit_ms: None,
            whole: None,
            whole_began: std::time::Instant::now(),
            whole_ends: None,
            stopped: None,
            looked: std::time::Instant::now(),
            end: None,
            doing: None,
            remote: None,
            recursion_levels: None,
        };
        // StartupMessage: protocol 3.0, user, database.
        let mut startup = 196608i32.to_be_bytes().to_vec();
        for (k, v) in [("user", login.user.as_str()), ("database", database_name), ("client_encoding", "UTF8")] {
            startup.extend_from_slice(k.as_bytes());
            startup.push(0);
            startup.extend_from_slice(v.as_bytes());
            startup.push(0);
        }
        startup.push(0);
        bridge.out.extend_from_slice(&((startup.len() + 4) as i32).to_be_bytes());
        bridge.out.extend_from_slice(&startup);
        let mut scram: Option<crate::auth::ScramClient> = None;
        loop {
            let frame = bridge.next().await.map_err(OpenRefused::Io)?;
            let (tag, body) = (frame.tag, frame.body.to_vec());
            match tag {
                b'R' => {
                    let kind = body.get(0..4).map_or(-1, |b| i32::from_be_bytes(b.try_into().unwrap()));
                    match kind {
                        0 => {}
                        3 => bridge.message(b'p', |b| {
                            b.extend_from_slice(password.as_bytes());
                            b.push(0);
                        }),
                        10 => {
                            let (client, first) = crate::auth::ScramClient::start(&login.user, &password, crate::auth::ChannelBinding::None);
                            scram = Some(client);
                            bridge.message(b'p', |b| {
                                b.extend_from_slice(b"SCRAM-SHA-256\0");
                                b.extend_from_slice(&(first.len() as i32).to_be_bytes());
                                b.extend_from_slice(first.as_bytes());
                            });
                        }
                        11 => {
                            let Some(s) = scram.as_mut() else { return Err(OpenRefused::Denied("SASL out of order".into())) };
                            let server_first = String::from_utf8_lossy(&body[4..]).into_owned();
                            let fin = s.respond(&server_first).map_err(OpenRefused::Denied)?;
                            bridge.message(b'p', |b| b.extend_from_slice(fin.as_bytes()));
                        }
                        12 => {
                            let Some(s) = scram.as_ref() else { return Err(OpenRefused::Denied("SASL out of order".into())) };
                            s.verify(&String::from_utf8_lossy(&body[4..])).map_err(OpenRefused::Denied)?;
                        }
                        k => return Err(OpenRefused::Denied(format!("the gateway asked for authentication method {k}, which a front-end node does not speak"))),
                    }
                }
                b'E' => {
                    let msg = body
                        .split(|&c| c == 0)
                        .find(|f| f.first() == Some(&b'M'))
                        .map(|f| String::from_utf8_lossy(&f[1..]).into_owned())
                        .unwrap_or_else(|| "refused".into());
                    return Err(OpenRefused::Denied(msg));
                }
                b'K' if body.len() >= 8 => {
                    bridge.pid = i32::from_be_bytes(body[0..4].try_into().unwrap());
                    bridge.key = i32::from_be_bytes(body[4..8].try_into().unwrap());
                }
                b'Z' => break,
                _ => {}
            }
        }
        let remote = Remote::new((bridge.pid, bridge.key), &login.user, database_name, port);
        let _ = bridge.told.set(SessionTold {
            cancel: remote.registration.session.clone(),
            limit_ms: None,
        });
        bridge.remote = Some(remote);
        bridge.tell_the_cluster().await.map_err(OpenRefused::Io)?;
        Ok(bridge)
    }

    /// On a front-end node: tells the session on the cluster, which no
    /// task-local of this node reaches, that it is a MySQL or SQL Server
    /// client's, of a MySQL client's that it may sum a boolean
    /// ([`BridgeOptions::lenient_booleans`]), and how deep its statements
    /// may recurse ([`recursion_default`]).
    /// Again after a `RESET ALL`, which takes it back. A cluster of
    /// an older release keeps a parameter it does not know, and reads it
    /// nowhere. Nothing for a session of this server's own.
    pub(crate) async fn tell_the_cluster(&mut self) -> io::Result<()> {
        let Some(remote) = &self.remote else {
            return Ok(());
        };
        let booleans = (remote.port == Some("mysql")).then_some(crate::core::statement_clock::BOOLEANS_PARAMETER);
        let levels = recursion_default(remote.port);
        let both = [crate::core::rql::assignment::IMPLICIT_PARAMETER, crate::core::statement_clock::FRONT_END_PARAMETER];
        for parameter in both.into_iter().chain(booleans) {
            self.query(&format!("SET {parameter} = on"));
            while self.next().await?.tag != b'Z' {}
        }
        if let Some(levels) = levels {
            self.tell_recursion(levels).await?;
        }
        Ok(())
    }

    /// Gives the session `levels` as its `cte::RECURSION_PARAMETER`. The
    /// error when it was not taken, which leaves it not known.
    async fn tell_recursion(&mut self, levels: u32) -> io::Result<Option<PgNotice>> {
        self.recursion_levels = None;
        self.query(&format!("SET {} = {levels}", crate::core::rql::cte::RECURSION_PARAMETER));
        let mut refused = None;
        loop {
            let frame = self.next().await?;
            match frame.tag {
                b'E' if refused.is_none() => refused = Some(PgNotice::parse(frame.body)),
                b'Z' => break,
                _ => {}
            }
        }
        if refused.is_none() {
            self.recursion_levels = Some(levels);
        }
        Ok(refused)
    }

    /// Before a statement of the client's: its recursive CTEs, and those of
    /// the views it reads, may fill `levels` levels. Says nothing to a
    /// session that has it so: one statement's own number is undone by the
    /// next that has none, and most sessions never hear of it. An older
    /// cluster takes it and stops nothing.
    #[cfg(any(feature = "mysql_wire", feature = "mssql_wire"))]
    pub(crate) async fn limit_recursion(&mut self, levels: u32) -> Result<(), PgNotice> {
        if self.recursion_levels == Some(levels) {
            return Ok(());
        }
        match Box::pin(self.tell_recursion(levels)).await {
            Ok(None) => Ok(()),
            Ok(Some(refused)) => Err(refused),
            Err(e) => Err(PgNotice { code: "08006".into(), message: e.to_string(), ..Default::default() }),
        }
    }

    /// The front end ran a `RESET ALL`, which `done` says went through: a
    /// session of this server's own is as it started again. Before
    /// [`Self::tell_the_cluster`].
    #[cfg(any(feature = "mysql_wire", feature = "mssql_wire"))]
    pub(crate) fn settings_reset(&mut self, done: bool, port: &str) {
        self.recursion_levels = recursion_default(Some(port)).filter(|_| done && self.remote.is_none());
    }

    /// Whether a transaction block is open (or failed and not yet closed).
    pub(crate) fn in_block(&self) -> bool {
        self.status != b'I'
    }

    /// Whether the session is on the cluster (a front-end node's).
    #[cfg(any(feature = "mysql_wire", feature = "mssql_wire"))]
    pub(crate) fn is_remote(&self) -> bool {
        self.remote.is_some()
    }

    /// Runs `sql` for its effect, its answer read to the end.
    #[cfg(any(feature = "mysql_wire", feature = "mssql_wire"))]
    pub(crate) async fn quietly(&mut self, sql: &str) -> Result<(), PgNotice> {
        self.query(sql);
        let mut failed = None;
        loop {
            match self.next().await {
                Ok(f) if f.tag == b'Z' => break,
                Ok(f) if f.tag == b'E' && failed.is_none() => failed = Some(PgNotice::parse(f.body)),
                Ok(_) => {}
                Err(e) => {
                    let lost = PgNotice { code: "08006".into(), message: e.to_string(), ..Default::default() };
                    return Err(failed.unwrap_or(lost));
                }
            }
        }
        failed.map_or(Ok(()), Err)
    }

    /// Tells the session to go, whatever it was cut off in, and waits
    /// ([`ENDING`] at most) until it has: its open transaction is put back.
    #[cfg(any(feature = "mysql_wire", feature = "mssql_wire"))]
    pub(crate) async fn leave(&mut self) {
        self.message(b'X', |_| {});
        let gone = async { while self.next().await.is_ok() {} };
        let _ = tokio::time::timeout(ENDING, gone).await;
    }

    /// Ends the session: Terminate, then the pipe is closed.
    pub(crate) async fn terminate(mut self) {
        self.message(b'X', |_| {});
        let _ = self.flush().await;
        let _ = self.io.shutdown().await;
    }
}

/// A TLS acceptor for a front end's listener: the certificate and key given,
/// or a self-signed pair made now, as pgwire's.
pub(crate) fn tls_acceptor(
    cert_path: Option<String>,
    key_path: Option<String>,
) -> io::Result<TlsAcceptor> {
    build_tls_acceptor(&TlsConfig {
        mode: TlsMode::Require,
        cert_path,
        key_path,
    })
}

/// [`tls_acceptor`], offering `alpn` (TDS 8.0 clients ask for `tds/8.0`).
/// The protocols are offered, not required: a client that names none is
/// served all the same.
pub(crate) fn tls_acceptor_with_alpn(
    cert_path: Option<String>,
    key_path: Option<String>,
    alpn: Vec<Vec<u8>>,
) -> io::Result<TlsAcceptor> {
    ensure_crypto_provider();
    let (certs, key) = match (&cert_path, &key_path) {
        (Some(cert_path), Some(key_path)) => load_tls_from_pem(cert_path, key_path)?,
        (None, None) => rastcp::cert::generate_self_signed_cert()
            .map_err(|e| io::Error::other(e.to_string()))?,
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "TLS needs both a certificate and a key, or neither",
            ));
        }
    };
    let mut config = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;
    config.alpn_protocols = alpn;
    // No TLS 1.3 tickets: TDS 7.x wraps the handshake in its own packets and
    // stops wrapping when the handshake ends, so a ticket written after that
    // point would reach a client expecting the other framing.
    config.send_tls13_tickets = 0;
    Ok(TlsAcceptor::from(StdArc::new(config)))
}

#[cfg(test)]
mod reading_tests {
    use super::*;
    use crate::core::cancel::{CancelReason, text_read};

    /// A front end's long pass ends with the session's time or a cancel, a
    /// walk that ran out of stack is an error too, and the session answers
    /// after each.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_front_ends_pass_ends_with_its_statement() {
        let catalog = DatabaseCatalog::open(None, "app").await.unwrap();
        let login = ProxiedLogin {
            user: "root".into(),
            superuser: true,
            authenticated: false,
            database: "app".into(),
            verifier: None,
            bootstrap_user: None,
            upstream_password: None,
        };
        let options = BridgeOptions {
            login,
            limits: ConnectionLimits::default(),
            watch: None,
            parameters: HashMap::from([("statement_timeout".to_string(), "50".to_string())]),
            lenient_booleans: true,
            implicit_assignment: true,
            room_given: false,
            port: None,
            end: None,
        };
        let mut bridge = PgBridge::open(catalog, "app", options).await.unwrap();
        // More than any statement reads before it is asked.
        let long = || (0..1_000).for_each(|_| text_read(1 << 20));
        let slow = || {
            std::thread::sleep(std::time::Duration::from_millis(80));
            long();
        };
        assert_eq!(bridge.reading(1 << 20, slow).unwrap_err().code, "57014", "the limit it started with");
        assert!(bridge.reading(100, slow).is_ok(), "a short text is not counted");
        bridge.limit_statements(Some(0));
        assert!(bridge.reading(1 << 20, slow).is_ok(), "no limit");
        let session = bridge.told.get().unwrap().cancel.clone();
        let cancelled = || {
            assert!(session.flag_current(CancelReason::UserRequest));
            long();
        };
        assert_eq!(bridge.reading(1 << 20, cancelled).unwrap_err().code, "57014", "a cancel finds it");
        assert!(!session.flag_current(CancelReason::UserRequest), "and nothing once it ended");
        let deep = || -> usize { crate::core::stack_limit::unwind_with(crate::core::stack_limit::MESSAGE.to_string()) };
        assert_eq!(bridge.reading(10, deep).unwrap_err().code, "54001");
        // The session's own limit is still the 50 ms.
        bridge.query("SET statement_timeout = 0");
        while bridge.next().await.unwrap().tag != b'Z' {}
        bridge.query("SELECT 7");
        let mut rows = 0;
        loop {
            match bridge.next().await.unwrap().tag {
                b'D' => rows += 1,
                b'Z' => break,
                _ => {}
            }
        }
        assert_eq!(rows, 1);
        bridge.terminate().await;
    }

    /// The first cell `sql` answers, or its error.
    async fn cell(bridge: &mut PgBridge, sql: &str) -> Result<String, String> {
        bridge.query(sql);
        let mut out = Ok(String::new());
        loop {
            let frame = bridge.next().await.unwrap();
            match frame.tag {
                b'D' => {
                    let cells = data_row_cells(frame.body).unwrap();
                    out = Ok(String::from_utf8_lossy(cells[0].unwrap_or(b"NULL")).into_owned());
                }
                b'E' => out = Err(PgNotice::parse(frame.body).message),
                b'Z' => return out,
                _ => {}
            }
        }
    }

    fn root() -> ProxiedLogin {
        ProxiedLogin {
            user: "root".into(),
            superuser: true,
            authenticated: false,
            database: "app".into(),
            verifier: None,
            bootstrap_user: None,
            upstream_password: None,
        }
    }

    fn opened_for(port: Option<&'static str>, parameters: &[(&str, &str)]) -> BridgeOptions {
        BridgeOptions {
            login: root(),
            limits: ConnectionLimits::default(),
            watch: None,
            parameters: parameters.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
            lenient_booleans: false,
            implicit_assignment: port.is_some(),
            room_given: false,
            port,
            end: None,
        }
    }

    /// Ten o'clock to PostgreSQL, and not to MySQL (`date_input`).
    const COMPACT: &str = "SELECT '1000'::time";

    /// A gateway's session is a PostgreSQL client's: it was read by MySQL's
    /// and SQL Server's rules, unlike the same client's on the shard's port.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_gateways_session_is_no_front_ends() {
        let catalog = DatabaseCatalog::open(None, "app").await.unwrap();
        let mut gateways = PgBridge::open(catalog.clone(), "app", opened_for(None, &[])).await.unwrap();
        assert_eq!(cell(&mut gateways, COMPACT).await.as_deref(), Ok("10:00:00"));
        for port in ["mysql", "tds"] {
            let mut own = PgBridge::open(catalog.clone(), "app", opened_for(Some(port), &[])).await.unwrap();
            assert!(cell(&mut own, COMPACT).await.is_err(), "{port}");
            cell(&mut own, "SET rdb.front_end = off").await.unwrap();
            assert!(cell(&mut own, COMPACT).await.is_err(), "{port}: its port decides");
            own.terminate().await;
        }
        // One that a front-end node opened says so, and takes it back.
        cell(&mut gateways, "SET rdb.front_end = on").await.unwrap();
        assert!(cell(&mut gateways, COMPACT).await.is_err());
        #[cfg(feature = "sharding")]
        {
            let session = crate::core::cancel::session_by_pid(gateways.pid).unwrap();
            assert!(session.read_by.lock().unwrap().1, "its parts on other shards are opened so");
        }
        cell(&mut gateways, "RESET ALL").await.unwrap();
        assert_eq!(cell(&mut gateways, COMPACT).await.as_deref(), Ok("10:00:00"));
        cell(&mut gateways, "BEGIN").await.unwrap();
        cell(&mut gateways, "SET LOCAL rdb.front_end = on").await.unwrap();
        cell(&mut gateways, "COMMIT").await.unwrap();
        assert_eq!(cell(&mut gateways, COMPACT).await.as_deref(), Ok("10:00:00"), "with its block");
        gateways.terminate().await;
        // Another shard's part of a front end's statement (`rshard::reads_as`).
        let mut part = PgBridge::open(catalog, "app", opened_for(None, &[("rdb.front_end", "on")])).await.unwrap();
        assert!(cell(&mut part, COMPACT).await.is_err());
        part.terminate().await;
    }

    /// A front-end node's session is on the cluster, over PostgreSQL's
    /// protocol, and is read there as its client's own server would.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_front_end_nodes_session_is_one_on_the_cluster_too() {
        let cluster = DatabaseCatalog::open(None, "app").await.unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let gateway = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            // One client after the other.
            for _ in 0..2 {
                let (socket, _) = listener.accept().await.unwrap();
                let context = ConnectionContext {
                    too_many: false,
                    arriving: None,
                    handshake_finished: Default::default(),
                    limits: ConnectionLimits::default(),
                    peer_uid: None,
                    peer_addr: None,
                };
                let auth = AuthConfig { method: crate::auth::AuthMethod::Trust, ..AuthConfig::default() };
                let _ = Box::pin(handle_connection(cluster.clone(), PgSock::Tcp(socket), None, TlsMode::Disable, auth, &context)).await;
            }
        });
        let here = DatabaseCatalog::open(None, "app").await.unwrap();
        let schema = here.get("app").unwrap();
        let mut bridge = PgBridge::open_remote(&gateway, schema.clone(), "app", root(), Some("mysql")).await.unwrap();
        // MySQL's `SUM(active)`, which PostgreSQL has not.
        cell(&mut bridge, "CREATE TABLE lb (id INT, active BOOLEAN)").await.unwrap();
        cell(&mut bridge, "INSERT INTO lb VALUES (1, true), (2, true), (3, false)").await.unwrap();
        const ACTIVE: &str = "SELECT sum(active) FROM lb";
        const LEVELS: &str = "SHOW rdb.recursion_levels";
        assert_eq!(cell(&mut bridge, LEVELS).await.as_deref(), Ok("1000"));
        assert_eq!(cell(&mut bridge, ACTIVE).await.as_deref(), Ok("2"));
        #[cfg(feature = "sharding")]
        {
            let session = crate::core::cancel::session_by_pid(bridge.pid).unwrap();
            assert!(session.read_by.lock().unwrap().2, "its parts on other shards are opened so");
        }
        assert!(cell(&mut bridge, COMPACT).await.is_err(), "told when it was opened");
        cell(&mut bridge, "RESET ALL").await.unwrap();
        assert_eq!(cell(&mut bridge, COMPACT).await.as_deref(), Ok("10:00:00"));
        assert!(cell(&mut bridge, ACTIVE).await.is_err());
        bridge.tell_the_cluster().await.unwrap();
        assert_eq!(cell(&mut bridge, LEVELS).await.as_deref(), Ok("1000"));
        assert_eq!(cell(&mut bridge, ACTIVE).await.as_deref(), Ok("2"));
        assert!(cell(&mut bridge, COMPACT).await.is_err(), "and again after a reset");
        assert_eq!(cell(&mut bridge, "SHOW rdb.implicit_assignment").await.as_deref(), Ok("on"));
        bridge.terminate().await;
        // SQL Server has no such sum either.
        let mut bridge = PgBridge::open_remote(&gateway, schema, "app", root(), Some("tds")).await.unwrap();
        assert!(cell(&mut bridge, COMPACT).await.is_err());
        assert!(cell(&mut bridge, ACTIVE).await.is_err());
        // How deep it may recurse is told there too: SQL Server's default,
        // then a statement's own, which the next one's takes back.
        let deep = |last: u32| format!("WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < {last}) SELECT count(*) FROM c");
        assert_eq!(cell(&mut bridge, &deep(101)).await.as_deref(), Ok("101"));
        let stopped = cell(&mut bridge, &deep(102)).await.unwrap_err();
        assert_eq!(crate::core::rql::cte::recursion_stopped_after(&stopped), Some(101), "{stopped}");
        #[cfg(any(feature = "mysql_wire", feature = "mssql_wire"))]
        {
            bridge.limit_recursion(150).await.unwrap();
            assert_eq!(cell(&mut bridge, &deep(102)).await.as_deref(), Ok("102"));
            bridge.limit_recursion(101).await.unwrap();
            assert!(cell(&mut bridge, &deep(102)).await.is_err());
        }
        bridge.terminate().await;
    }

    /// Catches a role's own number of connections told to a gateway as a shard
    /// that is away: it let the login go on.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_role_past_its_connections_is_refused_as_that() {
        let catalog = DatabaseCatalog::open(None, "app").await.unwrap();
        let options = |user: &str, superuser: bool| BridgeOptions {
            login: ProxiedLogin {
                user: user.into(),
                superuser,
                authenticated: true,
                database: "app".into(),
                verifier: None,
                bootstrap_user: None,
                upstream_password: None,
            },
            limits: ConnectionLimits::default(),
            watch: None,
            parameters: HashMap::new(),
            lenient_booleans: false,
            implicit_assignment: false,
            room_given: true,
            port: None,
            end: None,
        };
        let mut root = PgBridge::open(catalog.clone(), "app", options("root", true)).await.unwrap();
        root.query("CREATE ROLE narrow_clerk LOGIN CONNECTION LIMIT 1");
        loop {
            let frame = root.next().await.unwrap();
            match frame.tag {
                b'E' => panic!("{}", PgNotice::parse(frame.body).message),
                b'Z' => break,
                _ => {}
            }
        }
        let one = PgBridge::open(catalog.clone(), "app", options("narrow_clerk", false)).await.unwrap();
        let refused_with = |e: &io::Error| e.get_ref().and_then(|e| e.downcast_ref::<LoginRefused>()).map(|r| r.code);
        match PgBridge::open(catalog.clone(), "app", options("narrow_clerk", false)).await {
            Err(OpenRefused::Io(e)) => {
                assert_eq!(e.kind(), io::ErrorKind::ResourceBusy, "{e}");
                assert_eq!(refused_with(&e), Some(*b"53300"));
            }
            Err(_) => panic!("refused for another reason"),
            Ok(_) => panic!("it has one connection"),
        }
        one.terminate().await;
        // A role without CONNECT is told that, by its own code.
        for sql in ["CREATE ROLE kept_clerk LOGIN", "REVOKE CONNECT ON DATABASE app FROM PUBLIC"] {
            root.query(sql);
            loop {
                let frame = root.next().await.unwrap();
                match frame.tag {
                    b'E' => panic!("{}", PgNotice::parse(frame.body).message),
                    b'Z' => break,
                    _ => {}
                }
            }
        }
        match PgBridge::open(catalog, "app", options("kept_clerk", false)).await {
            Err(OpenRefused::Io(e)) => assert_eq!(refused_with(&e), Some(*b"42501"), "{e}"),
            Err(_) => panic!("refused for another reason"),
            Ok(_) => panic!("it may not connect"),
        }
        root.terminate().await;
    }

    /// What `DELETE` of a tenant relies on: a gateway keeps the session of a
    /// client that is connected, and the DROP ends it there and goes on.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_forced_drop_ends_a_session_its_front_end_keeps() {
        let catalog = DatabaseCatalog::open(None, "app").await.unwrap();
        catalog.create("gone").await.unwrap();
        let login = ProxiedLogin {
            user: "root".into(),
            superuser: true,
            authenticated: false,
            database: "gone".into(),
            verifier: None,
            bootstrap_user: None,
            upstream_password: None,
        };
        let options = BridgeOptions {
            login,
            limits: ConnectionLimits::default(),
            watch: None,
            parameters: HashMap::new(),
            lenient_booleans: false,
            implicit_assignment: false,
            room_given: false,
            port: None,
            end: None,
        };
        let mut bridge = PgBridge::open(catalog.clone(), "gone", options).await.unwrap();
        bridge.query("BEGIN");
        while bridge.next().await.unwrap().tag != b'Z' {}
        let dropped = catalog.drop_database_force("gone", "app");
        tokio::time::timeout(std::time::Duration::from_secs(20), dropped).await.expect("the drop ends").unwrap();
        assert!(catalog.get("gone").is_none());
        bridge.query("SELECT 1");
        // Told that it was ended, perhaps; then nothing.
        while let Ok(frame) = bridge.next().await {
            assert_eq!(frame.tag, b'E', "the session is gone");
        }
    }

    /// What a front end runs as one ends between two of its statements, with
    /// its time or a cancel. What puts it back still runs, and what follows.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_procedure_ends_between_its_statements() {
        /// The error `sql` ends with, if any.
        async fn run(bridge: &mut PgBridge, sql: &str) -> Option<String> {
            bridge.query(sql);
            let mut error = None;
            loop {
                let frame = bridge.next().await.unwrap();
                match frame.tag {
                    b'E' => error = Some(PgNotice::parse(frame.body).code),
                    b'Z' => return error,
                    _ => {}
                }
            }
        }
        async fn stops(bridge: &mut PgBridge) -> String {
            let steps = async {
                loop {
                    if let Err(e) = bridge.step().await {
                        return e.code;
                    }
                }
            };
            tokio::time::timeout(std::time::Duration::from_secs(20), steps).await.expect("the steps end")
        }
        let catalog = DatabaseCatalog::open(None, "app").await.unwrap();
        let login = ProxiedLogin {
            user: "root".into(),
            superuser: true,
            authenticated: false,
            database: "app".into(),
            verifier: None,
            bootstrap_user: None,
            upstream_password: None,
        };
        let options = BridgeOptions {
            login,
            limits: ConnectionLimits::default(),
            watch: None,
            parameters: HashMap::from([("statement_timeout".to_string(), "1000".to_string())]),
            lenient_booleans: true,
            implicit_assignment: true,
            room_given: false,
            port: None,
            end: None,
        };
        let mut bridge = PgBridge::open(catalog, "app", options).await.unwrap();
        assert!(bridge.begin_whole());
        assert!(!bridge.begin_whole(), "one inside another is a part of it");
        assert_eq!(run(&mut bridge, "SELECT 1").await, None);
        assert_eq!(stops(&mut bridge).await, "57014", "its time");
        assert!(bridge.was_stopped());
        assert!(bridge.step().await.is_err(), "and nothing more of it runs");
        assert_eq!(run(&mut bridge, "SELECT 1").await, None, "what puts it back does");
        bridge.end_whole();
        assert!(bridge.step().await.is_ok());

        bridge.limit_statements(Some(0));
        assert!(bridge.begin_whole());
        assert!(bridge.step().await.is_ok());
        cancel(bridge.pid, bridge.key);
        assert_eq!(stops(&mut bridge).await, "57014", "a cancel between two statements");
        bridge.end_whole();
        assert_eq!(run(&mut bridge, "SELECT 1").await, None, "the next is none of it");
        bridge.terminate().await;
    }

    /// A client connection that is ended through one of its sessions: what
    /// runs stops, also between statements, its other sessions end with it,
    /// and it opens no more.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_ended_client_stops_and_opens_nothing_more() {
        let wait = std::time::Duration::from_secs(20);
        let catalog = DatabaseCatalog::open(None, "app").await.unwrap();
        let end = StdArc::new(ClientEnd::default());
        let options = || BridgeOptions {
            login: ProxiedLogin {
                user: "root".into(),
                superuser: true,
                authenticated: false,
                database: "app".into(),
                verifier: None,
                bootstrap_user: None,
                upstream_password: None,
            },
            limits: ConnectionLimits::default(),
            watch: None,
            parameters: HashMap::new(),
            lenient_booleans: true,
            implicit_assignment: true,
            room_given: false,
            port: Some("mysql"),
            end: Some(end.clone()),
        };
        let mut bridge = PgBridge::open(catalog.clone(), "app", options()).await.unwrap();
        let mut side = PgBridge::open(catalog.clone(), "app", options()).await.unwrap();
        let listed = |pid: i32| crate::core::cancel::activities().into_iter().find(|(p, _)| *p == pid).map(|(_, a)| a);

        // A loop that sends the session nothing is shown at work.
        assert!(bridge.begin_whole());
        bridge.doing(b"CALL forever()");
        let shown = async {
            loop {
                bridge.step().await.unwrap();
                let a = listed(bridge.pid).unwrap();
                if a.state == "active" {
                    return a;
                }
            }
        };
        let a = tokio::time::timeout(wait, shown).await.expect("it is shown at work");
        assert_eq!((a.query.as_str(), a.protocol, a.user.as_str()), ("CALL forever()", "mysql", "root"));

        // Ended through its other session.
        assert!(!end.is_ended());
        crate::core::cancel::session_by_pid(side.pid).unwrap().terminate();
        tokio::time::timeout(wait, end.wait()).await.expect("the connection is told");
        let stopped = bridge.step().await.unwrap_err();
        assert_eq!((stopped.code.as_str(), stopped.message.as_str()), ("57P01", ENDED));
        assert!(bridge.was_stopped() && bridge.is_ended());
        bridge.end_whole();
        assert!(bridge.over().is_some(), "also with nothing running");
        let refused = PgBridge::open(catalog, "app", options()).await.err().expect("nothing more is opened");
        assert!(matches!(refused, OpenRefused::Io(e) if e.kind() == io::ErrorKind::ConnectionAborted));
        for b in [&mut bridge, &mut side] {
            let gone = async { while b.next().await.is_ok() {} };
            tokio::time::timeout(wait, gone).await.expect("its session is gone");
        }
    }

    #[test]
    fn a_session_is_reached_by_its_own_user_and_its_databases_superuser() {
        let me = |role: &'static str, superuser: bool| crate::core::policy_hooks::SessionContext {
            role,
            database: "reached",
            protocol: "mysql",
            superuser,
        };
        assert!(reaches(&me("a", false), "a", "reached"));
        assert!(!reaches(&me("a", false), "b", "reached"));
        assert!(reaches(&me("boss", true), "b", "reached"));
        assert!(!reaches(&me("a", false), "a", "elsewhere"), "the same name there is another account");
        // Another database's are the server's administrator's: the default
        // database's superuser.
        crate::core::policy_hooks::set_operator_database("reaches_operators");
        assert!(!reaches(&me("boss", true), "b", "elsewhere"), "a superuser of one database alone");
        let operator = crate::core::policy_hooks::SessionContext { database: "reaches_operators", ..me("boss", true) };
        assert!(reaches(&operator, "b", "elsewhere"));
    }
}

#[cfg(test)]
mod tenant_limit_tests {
    use super::*;
    use crate::auth::password_matches;

    /// Sockets that never log in fill their own share, not the logged-in
    /// customers'; without a policy every connection counts alike.
    #[test]
    fn sockets_that_never_log_in_do_not_fill_the_listener() {
        assert!(!listener_is_full(20, 15, 10, true), "5 logged in of 10");
        assert!(!listener_is_full(15, 5, 10, true), "10 logged in: the next may be the operator, who has a place");
        assert!(!listener_is_full(10, 10, 10, true), "10 silent sockets keep nobody out");
        let all = crate::core::arrivals::ALL;
        assert!(listener_is_full(all, all, 10, true), "all there may be logging in");
        assert!(!listener_is_full(9, 9, 10, false));
        assert!(listener_is_full(10, 9, 10, false));
        let count = StdArc::new(std::sync::atomic::AtomicUsize::new(0));
        let (one, before) = LoggingIn::enter(&count);
        assert_eq!(before, 0);
        assert_eq!(LoggingIn::enter(&count).1, 1, "and gone again with its guard");
        drop(one);
        assert_eq!(count.load(std::sync::atomic::Ordering::Acquire), 0);
    }

    /// A role with no password took the empty one (over TDS, and over MySQL
    /// for a client that sent it by full authentication).
    #[test]
    fn a_role_without_a_password_matches_none() {
        let real = crate::auth::build_scram_verifier("right");
        assert!(password_matches(Some(&real), "u", "right"));
        assert!(!password_matches(Some(&real), "u", "wrong"));
        assert!(!password_matches(None, "u", ""));
        assert!(!password_matches(None, "u", "stand-in"));
    }
}

#[cfg(all(test, any(feature = "mysql_wire", feature = "mssql_wire")))]
mod write_tests {
    use super::*;
    use std::time::Duration;

    /// A client that reads nothing is given up; a slow one gets it all.
    #[tokio::test]
    async fn a_client_that_does_not_read_is_given_up() {
        let bytes: Vec<u8> = (0..40_000u32).map(|n| n as u8).collect();
        let limit = Some(Duration::from_millis(300));
        let (mut server, _client) = tokio::io::duplex(1024);
        let e = write_within(&mut server, &bytes, limit).await.unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::TimedOut);

        let (mut server, mut client) = tokio::io::duplex(1024);
        let reading = tokio::spawn(async move {
            let (mut got, mut some) = (Vec::new(), [0u8; 1024]);
            while got.len() < 40_000 {
                tokio::time::sleep(Duration::from_millis(20)).await;
                let n = client.read(&mut some).await.unwrap();
                got.extend_from_slice(&some[..n]);
            }
            got
        });
        // Longer than the limit in all.
        write_within(&mut server, &bytes, limit).await.unwrap();
        assert!(reading.await.unwrap() == bytes);
    }
}
