//! One MySQL connection: handshake, authentication, and the command loop.
//!
//! **Statement atomicity.** In MySQL an error inside a transaction fails the
//! statement, not the transaction: the client may go on and commit what came
//! before it. In the engine (as in PostgreSQL) an error poisons the block. So
//! inside a transaction each statement runs under a savepoint, rolled back to
//! if the statement fails — except a deadlock or serialization failure, which
//! in MySQL rolls the whole transaction back and does here too.
//!
//! **Implicit transactions.** With `autocommit = 0`, MySQL opens a
//! transaction at the first statement and keeps it open until COMMIT or
//! ROLLBACK; DDL commits whatever is open first, as it does there.

use std::collections::{BTreeMap, HashMap};
use std::io;
use std::sync::Arc as StdArc;
use std::sync::atomic::Ordering;

use crate::core::fips::Sha256;
use tokio::io::AsyncWriteExt;

use rclite::Arc;

use crate::core::database::Database;
use crate::core::sql_scan::shown_spaces;
use crate::pgwire::held_wire::HeldWire;
use crate::pgwire::proxied::{
    BridgeOptions, OpenRefused, PgBridge, PgField, PgNotice, ProxiedLogin, data_row_cells,
    parse_row_description, tag_count,
};

use crate::pgwire::left_tables::{Later, MadeTables, end_session};

use super::admin::{self, Action, Assignment, Filter, Show, Target};
use super::lex::{self, Mode, Tok, Token};
use super::packet::{MyStream, Packets, Reader, put_lenenc_int};
use super::results::{self, MyColumn};
use super::translate::{self, Env, Forward, Kind, MyError, Value};
use super::{MyAuth, MyTls, Registered, SERVER_VERSION, Shared};

mod reports;
mod shown;
pub(crate) mod system_views;

/// The engine's `information_schema.columns`, as [`described_from`] reads it.
const ENGINE_COLUMNS: &str =
    "column_name, data_type, character_maximum_length, numeric_precision, numeric_scale, is_nullable, datetime_precision";

// Capability flags.
const CLIENT_LONG_PASSWORD: u32 = 1;
const CLIENT_FOUND_ROWS: u32 = 2;
const CLIENT_LONG_FLAG: u32 = 4;
const CLIENT_LOCAL_FILES: u32 = 128;
const CURSOR_TYPE_READ_ONLY: u8 = 1;
const SERVER_STATUS_CURSOR_EXISTS: u16 = 0x40;
const SERVER_STATUS_LAST_ROW_SENT: u16 = 0x80;
const CLIENT_CONNECT_WITH_DB: u32 = 8;
const CLIENT_NO_SCHEMA: u32 = 16;
const CLIENT_IGNORE_SPACE: u32 = 256;
const CLIENT_PROTOCOL_41: u32 = 512;
const CLIENT_INTERACTIVE: u32 = 1024;
const CLIENT_SSL: u32 = 2048;
const CLIENT_IGNORE_SIGPIPE: u32 = 4096;
const CLIENT_TRANSACTIONS: u32 = 8192;
const CLIENT_RESERVED: u32 = 16384;
const CLIENT_SECURE_CONNECTION: u32 = 32768;
const CLIENT_MULTI_STATEMENTS: u32 = 1 << 16;
const CLIENT_MULTI_RESULTS: u32 = 1 << 17;
const CLIENT_PS_MULTI_RESULTS: u32 = 1 << 18;
const CLIENT_PLUGIN_AUTH: u32 = 1 << 19;
const CLIENT_CONNECT_ATTRS: u32 = 1 << 20;
const CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA: u32 = 1 << 21;
const CLIENT_CAN_HANDLE_EXPIRED_PASSWORDS: u32 = 1 << 22;
const CLIENT_DEPRECATE_EOF: u32 = 1 << 24;

const SERVER_CAPABILITIES: u32 = CLIENT_LONG_PASSWORD
    | CLIENT_FOUND_ROWS
    | CLIENT_LONG_FLAG
    | CLIENT_LOCAL_FILES
    | CLIENT_CONNECT_WITH_DB
    | CLIENT_NO_SCHEMA
    | CLIENT_IGNORE_SPACE
    | CLIENT_PROTOCOL_41
    | CLIENT_INTERACTIVE
    | CLIENT_IGNORE_SIGPIPE
    | CLIENT_TRANSACTIONS
    | CLIENT_RESERVED
    | CLIENT_SECURE_CONNECTION
    | CLIENT_MULTI_STATEMENTS
    | CLIENT_MULTI_RESULTS
    | CLIENT_PS_MULTI_RESULTS
    | CLIENT_PLUGIN_AUTH
    | CLIENT_CONNECT_ATTRS
    | CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA
    | CLIENT_CAN_HANDLE_EXPIRED_PASSWORDS
    | CLIENT_DEPRECATE_EOF;

const PLUGIN: &str = "caching_sha2_password";

/// The savepoint each statement inside a transaction runs under.
const STATEMENT_SAVEPOINT: &str = "rdb_mysql_statement";

/// `SHA256(SHA256(password))` of a role's last full login, by database and
/// role, with the stored verifier it was checked against: a later fast login
/// is accepted only while the verifier is still the same, so a changed
/// password retires it.
fn fast_auth_cache() -> &'static parking_lot::Mutex<HashMap<(String, String), (String, [u8; 32])>> {
    static CACHE: std::sync::OnceLock<
        parking_lot::Mutex<HashMap<(String, String), (String, [u8; 32])>>,
    > = std::sync::OnceLock::new();
    CACHE.get_or_init(Default::default)
}

/// Equality that takes as long whichever byte differs.
fn constant_time_eq(a: &[u8; 32], b: &[u8; 32]) -> bool {
    a.iter()
        .zip(b.iter())
        .fold(0u8, |acc, (x, y)| acc | (x ^ y))
        == 0
}

fn sha256(parts: &[&[u8]]) -> [u8; 32] {
    let mut h = Sha256::new();
    for p in parts {
        h.update(p);
    }
    h.finalize()
}

/// Room to read a long text (`large_memory::text_need`), held while it is
/// taken apart: the engine asks for its own once the statement is sent.
async fn room_to_read(database: &str, sql: &[u8], mode: Mode) -> Result<Option<crate::core::large_memory::Room>, MyError> {
    use crate::core::large_memory::{room_for_text_in, text_need_by};
    let need = text_need_by(sql, |text, i| lex::skip(text, i, mode));
    if need == 0 {
        return Ok(None);
    }
    match Box::pin(room_for_text_in(database, sql.len() as u64, need)).await {
        Ok(room) => Ok(Some(room)),
        Err(e) => {
            Err(results::error_from_engine(&PgNotice { code: "53200".into(), message: e.to_string(), ..Default::default() }))
        }
    }
}

/// The most a session's `@variables` may take together.
const MOST_USER_VARS: usize = 16 << 20;

/// What the variables take together once `name` is `value`.
fn user_vars_with(vars: &HashMap<String, Value>, name: &str, value: &Value) -> usize {
    let size = |name: &str, value: &Value| 64 + name.len() + if let Value::Str(s) | Value::Num(s) = value { s.len() } else { 0 };
    let held: usize = vars.iter().filter(|(k, _)| k.as_str() != name).map(|(k, v)| size(k, v)).sum();
    held + size(name, value)
}

/// Whether `name` set to `value` would take the variables past what they may.
fn user_vars_full(vars: &HashMap<String, Value>, name: &str, value: &Value) -> bool {
    // One that takes nothing is always taken: it is how room is made.
    if !matches!(value, Value::Str(_) | Value::Num(_)) && vars.contains_key(name) {
        return false;
    }
    user_vars_with(vars, name, value) > MOST_USER_VARS
}

/// A prepared statement.
struct Prepared {
    /// The engine's name for it, or `None` when it is run as text at each
    /// execute (statements the engine cannot prepare: SET, SHOW, DDL).
    engine_name: Option<String>,
    kind: Kind,
    /// The original text, for statements run as text.
    sql: StdArc<[u8]>,
    params: usize,
    /// What `sql_safe_updates` refuses, asked at each execute
    /// (`translate::keyless_write`).
    keyless: bool,
    /// The `?`s of an INSERT's AUTO_INCREMENT column
    /// (`translate::auto_increment_parameters`).
    id_params: Vec<usize>,
    /// Its FROM's labels, for its result's columns.
    labels: reports::Labels,
    param_oids: Vec<u32>,
    /// The engine statement's text, to prepare it again with the types the
    /// client's values carry (`retype_for_numbers`).
    engine_sql: Option<StdArc<str>>,
    /// How many times it was prepared again, for a fresh engine name.
    retyped: u32,
    /// The parameter types the client last bound.
    param_types: Vec<(u8, bool)>,
    long_data: HashMap<u16, Vec<u8>>,
    /// The statement's place among what the session keeps, and its long
    /// data's, where that is counted.
    _kept: Option<crate::core::kept::Kept>,
    long_kept: Option<crate::core::kept::Kept>,
}

/// How a statement's rows reach the client.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Rows {
    Text,
    Binary,
}

/// What a statement ended as.
enum Outcome {
    /// A result set was sent.
    Rows {
        count: u64,
    },
    /// A command tag.
    Done {
        tag: String,
        insert_id: Option<u64>,
        returned: u64,
    },
    Failed(PgNotice),
}

/// What the engine is sent for one statement.
enum Request<'a> {
    Simple(&'a str),
    Bound {
        statement: &'a str,
        params: Vec<(i16, Option<Vec<u8>>)>,
    },
}

pub(crate) struct Session {
    io: Packets,
    shared: StdArc<Shared>,
    caps: u32,
    conn_id: u32,
    user: String,
    login: ProxiedLogin,
    bridge: Option<PgBridge>,
    vars: BTreeMap<String, Value>,
    user_vars: HashMap<String, Value>,
    /// `PREPARE name FROM '…'`: the session's SQL-level prepared statements,
    /// by lowercased name, as their text.
    sql_prepared: HashMap<String, (StdArc<str>, Option<crate::core::kept::Kept>)>,
    /// What its prepared statements and variables take, where that has a
    /// limit; and the variables' place in it.
    kept: crate::core::kept::Account,
    vars_kept: Option<crate::core::kept::Kept>,
    last_insert_id: u64,
    found_rows: u64,
    row_count: i64,
    warnings: Vec<(String, u16, String)>,
    /// The ON UPDATE CURRENT_TIMESTAMP columns of each table, read before a
    /// write is translated.
    on_update: HashMap<String, Vec<String>>,
    /// Columns declared with capitals, by table (`translate::NAMES_TABLE`):
    /// engine name → as declared. Read for a statement with a `*`, again
    /// after DDL here or once `NAMES_TTL` has passed (another session's DDL).
    names: HashMap<String, HashMap<String, String>>,
    /// MySQL's `information_schema.columns` for this statement, built when it
    /// reads that view (`load_columns_view`), for the translator.
    columns_view: Option<String>,
    /// MySQL's other system views the statement names (`load_system_views`).
    system_views: HashMap<&'static str, system_views::SystemView>,
    names_read: Option<(String, std::time::Instant)>,
    /// The labels of the running statement's FROM, and where a result's
    /// columns come from (`describe_fields`).
    labels: reports::Labels,
    origins: reports::Origins,
    /// TEMPORARY tables: their name → the table that holds them (the engine
    /// has no temporary tables; see [`crate::sqlcompat::TEMP_PREFIX`]).
    temp_tables: HashMap<String, String>,
    /// The tables themselves, in whatever database, for the end.
    made: MadeTables,
    temp_prefix: String,
    /// Open cursors (an execute with CURSOR_TYPE_READ_ONLY), by statement:
    /// the columns and the rows not fetched yet.
    cursors: HashMap<u32, (Vec<MyColumn>, HeldWire)>,
    /// The error last written, for a procedure's handlers.
    last_error: Option<MyError>,
    /// How deep in CALLs.
    call_depth: u32,
    statements: HashMap<u32, Prepared>,
    next_statement: u32,
    next_isolation: Option<String>,
    next_read_only: Option<bool>,
    /// Foreign keys left out while FOREIGN_KEY_CHECKS is 0, with the
    /// database each belongs to: a dump of several databases switches
    /// between them before it turns the checks on.
    deferred_fks: Vec<(String, String)>,
    /// Set while a statement over another database runs in it.
    away: Option<Away>,
    /// The isolation level the open transaction was started with, when it
    /// was named there.
    block_isolation: Option<String>,
    registered: StdArc<Registered>,
    /// Its database's questions counter (`Shared::questions_of`).
    questions: StdArc<std::sync::atomic::AtomicU64>,
    peer_watch: Option<StdArc<crate::pgwire::PeerWatch>>,
}

/// The session's own database, while a statement runs in another one.
struct Away {
    database: String,
    /// Whether the session's transaction is open (the other database's
    /// session has none).
    in_block: bool,
}

/// Gives `own` back what `visited` went on with of it
/// ([`PgBridge::go_on_from`]), or that it was stopped there: what puts things
/// back then is no part of it here either.
fn go_back_from(own: &mut PgBridge, visited: &mut PgBridge) {
    own.end_whole();
    own.go_on_from(visited);
}

/// What [`Session::enter_database`] put aside.
struct Home {
    bridge: PgBridge,
    login: ProxiedLogin,
    names: HashMap<String, HashMap<String, String>>,
    names_read: Option<(String, std::time::Instant)>,
    temp_tables: HashMap<String, String>,
}

pub(crate) async fn serve_connection(
    stream: MyStream,
    peer: String,
    peer_uid: Option<u32>,
    shared: StdArc<Shared>,
    over_limit: bool,
    // Held until it has.
    logging_in: (crate::pgwire::proxied::LoggingIn, crate::core::arrivals::Arrival),
) -> io::Result<()> {
    let _ = peer_uid;
    #[cfg(unix)]
    let watch = {
        use std::os::fd::AsFd;
        crate::pgwire::proxied::peer_watch_of(stream.as_fd())
    };
    #[cfg(not(unix))]
    let watch = {
        use std::os::windows::io::AsSocket;
        crate::pgwire::proxied::peer_watch_of(stream.as_socket())
    };
    let mut io = Packets::new(stream);
    // Held for the life of the connection, which has it alone.
    let number = crate::core::cancel::ConnectionNumber::new();
    let conn_id = number.get();
    let nonce = {
        let mut n = [0u8; 20];
        crate::auth::fill_random(&mut n);
        // The scramble is sent NUL-terminated: no NUL inside it.
        for b in n.iter_mut() {
            *b = (*b % 94) + 33;
        }
        n
    };

    let deadline = crate::core::arrivals::login_time(shared.config.limits.handshake_timeout);
    let login = tokio::time::timeout(
        deadline,
        crate::core::arrivals::FROM.scope(
            crate::core::arrivals::address_of(&peer),
            handshake(&mut io, &shared, conn_id, &nonce, over_limit),
        ),
    )
    .await;
    let (caps, user, database, login) = match login {
        Ok(Ok(Some(done))) => done,
        Ok(Ok(None)) => return Ok(()),
        Ok(Err(e)) => return Err(e),
        Err(_) => {
            let error = MyError::new(1043, "08S01", "Bad handshake: authentication timed out");
            results::write_err(&mut io, &error);
            let _ = io.flush().await;
            return Ok(());
        }
    };
    // Logged in. Under a policy its session takes one of the port's places
    // when it opens (`tenant_limits::open`). Without one the count at accept
    // was of every connection, and `over_limit` was the whole answer.
    drop(logging_in);
    if crate::pgwire::proxied::node_is_full(
        shared.active.load(Ordering::Acquire),
        shared.logging_in.load(Ordering::Acquire),
        shared.config.limits.max_connections,
    ) {
        results::write_err(&mut io, &MyError::new(1040, "08004", "Too many connections"));
        return io.flush().await;
    }

    let registered = StdArc::new(Registered {
        user: user.clone(),
        host: peer.clone(),
        database: parking_lot::Mutex::new(database.clone()),
        cancel: parking_lot::Mutex::new(None),
        end: Default::default(),
        since: std::time::Instant::now(),
        query: parking_lot::Mutex::new(None),
    });
    super::registry().lock().insert(conn_id, registered.clone());

    // Logged in: packets up to max_allowed_packet, and read ahead.
    io.max_packet = super::packet::MAX_ALLOWED_PACKET;
    io.exact = false;
    io.receiving.of(&database);
    let tls = io.stream.is_secure();
    let port = shared.config.tcp.as_ref().map(|t| t.1).unwrap_or(0);
    let limit = shared.config.limits.max_connections;
    let mut session = Session {
        io,
        shared: shared.clone(),
        caps,
        conn_id,
        user,
        login,
        bridge: None,
        vars: admin::initial_variables(tls, port, limit),
        user_vars: HashMap::new(),
        sql_prepared: HashMap::new(),
        kept: Default::default(),
        vars_kept: None,
        last_insert_id: 0,
        found_rows: 0,
        row_count: -1,
        warnings: Vec::new(),
        on_update: HashMap::new(),
        names: HashMap::new(),
        columns_view: None,
        system_views: HashMap::new(),
        names_read: None,
        labels: Default::default(),
        origins: Default::default(),
        temp_tables: HashMap::new(),
        made: MadeTables::default(),
        temp_prefix: crate::sqlcompat::temp_table_prefix(
            "my",
            crate::sqlcompat::next_connection_id(),
        ),
        cursors: HashMap::new(),
        last_error: None,
        call_depth: 0,
        statements: HashMap::new(),
        next_statement: 1,
        next_isolation: None,
        next_read_only: None,
        deferred_fks: Vec::new(),
        away: None,
        block_isolation: None,
        registered,
        questions: Default::default(),
        peer_watch: watch,
    };
    session.limit_writes();
    let end = session.registered.end.clone();
    let serving = async {
        match session.open(&database).await {
            Ok(()) => {
                crate::pgwire::left_tables::claim(&session.login.user, || session.later());
                let status = session.status(false);
                results::write_ok(&mut session.io, 0, 0, status, 0, "", false);
                session.io.flush().await?;
                session.command_loop().await
            }
            Err(error) => {
                session.err(&error);
                session.io.flush().await
            }
        }
    };
    let result = tokio::select! {
        biased;
        done = serving => done,
        // Ended, and still waiting for a client that does not read.
        _ = end.overdue() => Ok(()),
    };
    super::registry().lock().remove(&conn_id);
    // Cut off, the session may be one of another database it was visiting.
    let clean = result.is_ok() && !end.is_ended();
    let (bridge, made) = (session.bridge.take(), std::mem::take(&mut session.made));
    let later = (!made.is_empty()).then(|| session.later());
    Box::pin(end_session(bridge, made, clean, later)).await;
    // (A client that does not read would keep its place.)
    let wait = if end.is_ended() || result.is_err() { 1 } else { 10 };
    let _ = tokio::time::timeout(std::time::Duration::from_secs(wait), session.io.stream.shutdown()).await;
    result
}

type Login = (u32, String, String, ProxiedLogin);

/// The handshake and authentication. `None` when the client was refused
/// (and told why).
async fn handshake(
    io: &mut Packets,
    shared: &StdArc<Shared>,
    conn_id: u32,
    nonce: &[u8; 20],
    over_limit: bool,
) -> io::Result<Option<Login>> {
    let tls_offered = shared.acceptor.is_some();
    let mut caps = SERVER_CAPABILITIES;
    if tls_offered {
        caps |= CLIENT_SSL;
    }
    // Protocol::HandshakeV10
    let mut p = Vec::with_capacity(128);
    p.push(10);
    p.extend_from_slice(SERVER_VERSION.as_bytes());
    p.push(0);
    p.extend_from_slice(&conn_id.to_le_bytes());
    p.extend_from_slice(&nonce[..8]);
    p.push(0);
    p.extend_from_slice(&(caps as u16).to_le_bytes());
    p.push(results::CHARSET_UTF8MB4_BIN as u8);
    p.extend_from_slice(&results::STATUS_AUTOCOMMIT.to_le_bytes());
    p.extend_from_slice(&((caps >> 16) as u16).to_le_bytes());
    p.push(21);
    p.extend_from_slice(&[0u8; 10]);
    p.extend_from_slice(&nonce[8..]);
    p.push(0);
    p.extend_from_slice(PLUGIN.as_bytes());
    p.push(0);
    io.seq = 0;
    io.packet(&p);
    io.flush().await?;

    let mut response = io.read().await?;
    let mut client_caps = Reader::new(&response).u32().unwrap_or(0);
    // SSLRequest: the short form of the response, then TLS.
    if client_caps & CLIENT_SSL != 0 && response.len() == 32 {
        let Some(acceptor) = shared.acceptor.clone().filter(|_| tls_offered) else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "client asked for TLS, which is not offered",
            ));
        };
        if io.has_buffered_input() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "data after the SSL request",
            ));
        }
        let seq = io.seq;
        let plain = std::mem::replace(&mut io.stream, MyStream::Upgrading);
        let aborted =
            |e: io::Error| io::Error::new(io::ErrorKind::ConnectionAborted, e.to_string());
        io.stream = match plain {
            MyStream::Tcp(tcp) => {
                MyStream::Tls(Box::new(acceptor.accept(tcp).await.map_err(aborted)?))
            }
            #[cfg(unix)]
            MyStream::Unix(unix) => {
                MyStream::TlsUnix(Box::new(acceptor.accept(unix).await.map_err(aborted)?))
            }
            _ => return Err(io::Error::other("TLS asked for twice")),
        };
        io.seq = seq;
        response = io.read().await?;
        client_caps = Reader::new(&response).u32().unwrap_or(0);
    }

    let refuse = |io: &mut Packets, error: MyError| {
        results::write_err(io, &error);
    };
    if over_limit {
        refuse(io, MyError::new(1040, "08004", "Too many connections"));
        io.flush().await?;
        return Ok(None);
    }
    if client_caps & CLIENT_PROTOCOL_41 == 0 {
        refuse(
            io,
            MyError::new(
                1043,
                "08S01",
                "Bad handshake: the client does not speak protocol 4.1",
            ),
        );
        io.flush().await?;
        return Ok(None);
    }
    if shared.config.tls == MyTls::Require && !io.stream.is_secure() {
        refuse(
            io,
            MyError::new(
                3159,
                "HY000",
                "Connections using insecure transport are prohibited while --require_secure_transport=ON.",
            ),
        );
        io.flush().await?;
        return Ok(None);
    }

    // Protocol::HandshakeResponse41
    let mut r = Reader::new(&response);
    let _caps = r.u32()?;
    let _max_packet = r.u32()?;
    let _charset = r.u8()?;
    r.bytes(23)?;
    let user = String::from_utf8_lossy(r.cstr()?).into_owned();
    let auth_response: Vec<u8> = if client_caps & CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA != 0 {
        r.lenenc_str()?.to_vec()
    } else if client_caps & CLIENT_SECURE_CONNECTION != 0 {
        let n = r.u8()? as usize;
        r.bytes(n)?.to_vec()
    } else {
        r.cstr()?.to_vec()
    };
    let mut database = String::new();
    if client_caps & CLIENT_CONNECT_WITH_DB != 0 && r.remaining() > 0 {
        database = String::from_utf8_lossy(r.cstr()?).into_owned();
    }
    let mut plugin = String::new();
    if client_caps & CLIENT_PLUGIN_AUTH != 0 && r.remaining() > 0 {
        plugin = String::from_utf8_lossy(r.cstr()?).into_owned();
    }
    let caps = client_caps & (SERVER_CAPABILITIES | CLIENT_SSL);
    if database.is_empty() {
        database = shared.catalog.default_name().to_string();
    }
    // Under a tenancy policy an unknown database is refused as a wrong
    // password is, after the same exchange and the same work: before login
    // nobody is told which customers this server has. The role is then
    // looked up in the default database and whatever that finds is not taken.
    // (A front-end node checks no password itself, so it has no such answer
    // to give.)
    let quiet = crate::core::policy_hooks::installed() && crate::pgwire::proxied::upstream().is_none();
    let found = shared.catalog.get(&database);
    let exists = found.is_some();
    let looked_in = found.or_else(|| {
        if quiet { shared.catalog.get(shared.catalog.default_name()) } else { None }
    });
    let Some(db) = looked_in else {
        refuse(
            io,
            MyError::new(1049, "42000", format!("Unknown database '{database}'")),
        );
        io.flush().await?;
        return Ok(None);
    };

    let method = if io.stream.is_unix() {
        shared
            .config
            .socket
            .as_ref()
            .and_then(|s| s.auth)
            .unwrap_or(shared.config.auth)
    } else {
        shared.config.auth
    };
    let login = match method {
        // As the named role, with its attributes (`auth::trust_login`).
        MyAuth::Trust => match crate::auth::trust_login(&db, &user, Some(&shared.config.bootstrap_user)).await {
            Ok(superuser) if exists => ProxiedLogin {
                user: user.clone(),
                superuser,
                authenticated: false,
                database: database.clone(),
                verifier: None,
                bootstrap_user: Some(shared.config.bootstrap_user.clone()),
                upstream_password: None,
            },
            _ => {
                refuse(
                    io,
                    MyError::new(1045, "28000", format!("Access denied for user '{user}' (using password: NO)")),
                );
                io.flush().await?;
                return Ok(None);
            }
        },
        MyAuth::Password => {
            match authenticate(io, &db, exists, &user, &database, auth_response, &plugin, nonce).await? {
                Some(login) => login,
                None => {
                    refuse(
                        io,
                        MyError::new(
                            1045,
                            "28000",
                            format!("Access denied for user '{user}' (using password: YES)"),
                        ),
                    );
                    io.flush().await?;
                    return Ok(None);
                }
            }
        }
    };
    Ok(Some((caps, user, database, login)))
}

/// This process's RSA key for `caching_sha2_password`'s full authentication
/// over plain TCP, and its public half as PEM: made at the first request,
/// kept for the process's life (MySQL keeps one too; clients fetch it each
/// time, so a restart changing it is harmless). `None` if it cannot be made.
fn rsa_key() -> Option<&'static (aws_lc_rs::rsa::OaepPrivateDecryptingKey, String)> {
    static KEY: std::sync::OnceLock<Option<(aws_lc_rs::rsa::OaepPrivateDecryptingKey, String)>> = std::sync::OnceLock::new();
    KEY.get_or_init(|| {
        use aws_lc_rs::encoding::AsDer;
        use base64::Engine;
        let private = aws_lc_rs::rsa::PrivateDecryptingKey::generate(aws_lc_rs::rsa::KeySize::Rsa2048).ok()?;
        let der = private.public_key().as_der().ok()?;
        let b64 = base64::engine::general_purpose::STANDARD.encode(der.as_ref());
        let mut pem = String::from("-----BEGIN PUBLIC KEY-----\n");
        for line in b64.as_bytes().chunks(64) {
            pem.push_str(std::str::from_utf8(line).ok()?);
            pem.push('\n');
        }
        pem.push_str("-----END PUBLIC KEY-----\n");
        Some((aws_lc_rs::rsa::OaepPrivateDecryptingKey::new(private).ok()?, pem))
    })
    .as_ref()
}

/// `caching_sha2_password`. `None` for a refused login. `exists` is false
/// when `database` only stands in for one that is not there: the exchange is
/// the same and no role is found.
#[allow(clippy::too_many_arguments)]
async fn authenticate(
    io: &mut Packets,
    database: &Arc<Database>,
    exists: bool,
    user: &str,
    database_name: &str,
    mut response: Vec<u8>,
    plugin: &str,
    nonce: &[u8; 20],
) -> io::Result<Option<ProxiedLogin>> {
    if plugin != PLUGIN {
        // AuthSwitchRequest to ours.
        let mut p = vec![0xfe];
        p.extend_from_slice(PLUGIN.as_bytes());
        p.push(0);
        p.extend_from_slice(nonce);
        p.push(0);
        io.packet(&p);
        io.flush().await?;
        response = io.read().await?;
    }
    // A front-end node (B4.7) holds no roles: the client's password, taken
    // by full authentication over TLS, is what the bridge logs in to the
    // gateway with, and the cluster checks it there.
    if crate::pgwire::proxied::upstream().is_some() {
        io.packet(&[0x01, 0x04]);
        io.flush().await?;
        let answer = io.read().await?;
        if answer.as_slice() == [0x02] || !io.stream.is_secure() {
            let error = MyError::new(2061, "HY000", "Authentication through a front-end node requires TLS");
            results::write_err(io, &error);
            io.flush().await?;
            return Err(io::Error::new(io::ErrorKind::PermissionDenied, "a front-end login needs TLS"));
        }
        let password = String::from_utf8_lossy(answer.strip_suffix(&[0]).unwrap_or(&answer)).into_owned();
        return Ok(Some(ProxiedLogin {
            user: user.to_string(),
            superuser: false,
            authenticated: true,
            database: database_name.to_string(),
            verifier: None,
            bootstrap_user: None,
            upstream_password: Some(crate::pgwire::proxied::Secret(password)),
        }));
    }
    let role = crate::auth::lookup_role(database, user).await.filter(|_| exists);
    let verifier = role.as_ref().and_then(|r| r.verifier.clone());
    let may_login = role.as_ref().map(|r| r.can_login).unwrap_or(false);
    let superuser = role.as_ref().map(|r| r.is_superuser).unwrap_or(false);
    let blocking = tokio::runtime::Handle::current();
    let fingerprint = verifier.as_ref().map(|v| v.to_stored()).unwrap_or_default();
    let key = (database_name.to_string(), user.to_string());
    let login = ProxiedLogin {
        user: user.to_string(),
        superuser,
        authenticated: true,
        database: database_name.to_string(),
        verifier: verifier.as_ref().map(|v| v.to_stored()),
        bootstrap_user: None,
        upstream_password: None,
    };

    // Fast path: a scramble against the cached hash.
    if response.len() == 32 {
        let cached = fast_auth_cache().lock().get(&key).cloned();
        if let Some((stored, h2)) = cached {
            if stored == fingerprint && may_login {
                let k = sha256(&[&h2, nonce]);
                let mut h1 = [0u8; 32];
                for i in 0..32 {
                    h1[i] = response[i] ^ k[i];
                }
                if constant_time_eq(&sha256(&[&h1]), &h2) {
                    io.packet(&[0x01, 0x03]);
                    return Ok(Some(login));
                }
            }
        }
    }
    // Empty password.
    if response.is_empty() {
        let proven = crate::auth::check_password(&blocking, database_name, verifier, user, "").await;
        return Ok((proven && may_login).then_some(login));
    }
    // Full authentication: the password itself, over TLS or the socket.
    io.packet(&[0x01, 0x04]);
    io.flush().await?;
    let answer = io.read().await?;
    let password = if answer.as_slice() == [0x02] {
        // A request for the server's RSA key, as a client on plain TCP makes
        // (PHP's mysqlnd, Connector/NET with AllowPublicKeyRetrieval): the
        // key, then the password XORed with the scramble and encrypted to it
        // (RSA-OAEP with SHA-1, MySQL's). Refused, every PHP application
        // without TLS failed its first login after each restart ("MySQL
        // server has gone away") until some client had logged in over TLS.
        let Some((key, pem)) = rsa_key() else {
            let error = MyError::new(2061, "HY000", "Authentication requires a secure connection: connect with TLS for the first login");
            results::write_err(io, &error);
            io.flush().await?;
            return Err(io::Error::new(io::ErrorKind::PermissionDenied, "RSA key requested"));
        };
        let mut p = vec![0x01];
        p.extend_from_slice(pem.as_bytes());
        io.packet(&p);
        io.flush().await?;
        let sealed = io.read().await?;
        let mut buf = zeroize::Zeroizing::new(vec![0u8; key.min_output_size()]);
        let Ok(plain) = key.decrypt(&aws_lc_rs::rsa::OAEP_SHA1_MGF1SHA1, &sealed, &mut buf[..], None) else {
            return Ok(None);
        };
        let mut plain = zeroize::Zeroizing::new(plain.to_vec());
        for (i, b) in plain.iter_mut().enumerate() {
            *b ^= nonce[i % nonce.len()];
        }
        let text = plain.strip_suffix(&[0]).unwrap_or(&plain);
        String::from_utf8_lossy(text).into_owned()
    } else {
        if !io.stream.is_secure() {
            return Ok(None);
        }
        let password = answer.strip_suffix(&[0]).unwrap_or(&answer);
        String::from_utf8_lossy(password).into_owned()
    };
    // The password first, whatever the role is: a refusal that skipped it
    // came back sooner, which told a missing role from a wrong password.
    let proven = crate::auth::check_password(&blocking, database_name, verifier.clone(), user, &password).await;
    if !proven || !may_login {
        return Ok(None);
    }
    // RD3: an md5 verifier's login is warned about.
    crate::auth::warn_if_md5_login(verifier.as_ref(), user, database_name, "mysql");
    let h1 = sha256(&[password.as_bytes()]);
    let h2 = sha256(&[&h1]);
    fast_auth_cache().lock().insert(key, (fingerprint, h2));
    Ok(Some(login))
}

impl Env for Session {
    fn system_variable(&self, name: &str) -> Option<Value> {
        match name {
            "warning_count" => Some(Value::Int(self.warnings.len() as i64)),
            "error_count" => Some(Value::Int(0)),
            "identity" | "last_insert_id" => Some(Value::Int(self.last_insert_id as i64)),
            "hostname" => Some(Value::Str("localhost".into())),
            "pseudo_thread_id" => Some(Value::Int(self.conn_id as i64)),
            "in_transaction" => Some(Value::Int(self.in_transaction() as i64)),
            _ => self.vars.get(name).cloned(),
        }
    }
    fn user_variable(&self, name: &str) -> Value {
        self.user_vars.get(name).cloned().unwrap_or(Value::Null)
    }
    fn database(&self) -> &Arc<Database> {
        &self
            .bridge
            .as_ref()
            .expect("a session after authentication has a bridge")
            .database
    }
    fn database_name(&self) -> &str {
        self.bridge
            .as_ref()
            .map(|b| b.database_name.as_str())
            .unwrap_or("")
    }
    fn session_database(&self) -> &str {
        match &self.away {
            Some(away) => &away.database,
            None => self.database_name(),
        }
    }
    fn last_insert_id(&self) -> u64 {
        self.last_insert_id
    }
    fn found_rows(&self) -> u64 {
        self.found_rows
    }
    fn row_count(&self) -> i64 {
        self.row_count
    }
    fn connection_id(&self) -> u32 {
        self.conn_id
    }
    fn user(&self) -> &str {
        &self.user
    }
    fn on_update_columns(&self, table: &str) -> Vec<String> {
        self.on_update.get(table).cloned().unwrap_or_default()
    }
    fn declared_columns(&self, table: &str) -> Option<&HashMap<String, String>> {
        self.names.get(table)
    }
    fn mysql_columns_view(&self) -> Option<&str> {
        self.columns_view.as_deref()
    }
    fn mysql_system_view(&self, name: &str) -> Option<&system_views::SystemView> {
        self.system_views.get(name)
    }
    fn mysql_system_view_of(&self, sql: &str) -> Option<&system_views::SystemView> {
        self.system_views.values().find(|v| sql.starts_with(&v.sql))
    }
    fn mode(&self) -> Mode {
        Mode::from_sql_mode(
            self.vars
                .get("sql_mode")
                .and_then(|v| v.text())
                .as_deref()
                .unwrap_or(""),
        )
    }
}

/// A running statement of a session in `database` as the process list shows
/// it: its first 256 characters, cut where a secret starts, MySQL's own
/// password clause (`IDENTIFIED BY 'x'`) included.
fn process_info(database: &str, text: &str) -> String {
    crate::core::redact::in_database(database, || crate::core::redact::statement_bounded(text, 256))
}

impl Session {
    /// This session, as the tenancy policy is asked about it.
    fn context(&self) -> crate::core::policy_hooks::SessionContext<'_> {
        crate::core::policy_hooks::SessionContext {
            role: &self.user,
            database: self.database_name(),
            protocol: "mysql",
            superuser: self.login.superuser,
        }
    }

    /// Whether database `name` exists as far as this session is told: one
    /// the policy hides is answered as one that is not there.
    fn knows_database(&self, name: &str) -> bool {
        crate::core::policy_hooks::tenancy().may_see_database(&self.context(), name)
            && self.shared.catalog.get(name).is_some()
    }

    /// Whether this session may see and end the MySQL connection `other`: by
    /// the same rights as a session of any protocol.
    fn reaches(&self, other: &Registered) -> bool {
        crate::pgwire::proxied::reaches(&self.context(), &other.user, other.database.lock().as_str())
    }

    /// The databases this session is told of, MySQL's `information_schema`
    /// among them (SHOW DATABASES).
    fn databases_shown(&self) -> Vec<String> {
        let mut names = crate::core::policy_hooks::visible_databases(&self.context(), self.shared.catalog.names());
        names.push("information_schema".into());
        names.sort();
        names.dedup();
        names
    }

    /// SHOW PROCESSLIST's rows: the connections this session could KILL, as
    /// MySQL shows them without the PROCESS privilege. A statement's text
    /// holds its values, and every customer's are in here.
    fn connections_shown(&self) -> Vec<Vec<Option<String>>> {
        let mut rows: Vec<Vec<Option<String>>> = super::registry()
            .lock()
            .iter()
            .filter(|(_, r)| self.reaches(r))
            .map(|(id, r)| {
                let query = r.query.lock().as_deref().map(|text| process_info(&r.database.lock(), text));
                vec![
                    Some(id.to_string()),
                    Some(r.user.clone()),
                    Some(r.host.clone()),
                    Some(r.database.lock().clone()),
                    Some(if query.is_some() { "Query" } else { "Sleep" }.into()),
                    Some(r.since.elapsed().as_secs().to_string()),
                    Some(String::new()),
                    query,
                ]
            })
            .collect();
        // The sessions of the other protocols, under the process ids
        // `pg_stat_activity` has: `KILL` takes them too.
        let me = self.context();
        for (pid, a) in crate::core::cancel::activities() {
            if a.protocol == "mysql"
                || a.state == "starting"
                || !crate::pgwire::proxied::reaches(&me, &a.user, &a.database)
            {
                continue;
            }
            let active = a.state == "active";
            let since = if active { a.query_start.unwrap_or(a.state_change) } else { a.state_change };
            let host = match (a.client_addr, a.client_port) {
                (Some(ip), Some(port)) => std::net::SocketAddr::new(ip, port).to_string(),
                (Some(ip), None) => ip.to_string(),
                _ => String::new(),
            };
            let info = (active && !a.query.is_empty()).then(|| process_info(&a.database, &a.query));
            rows.push(vec![
                Some(pid.to_string()),
                Some(a.user),
                Some(host),
                Some(a.database),
                Some(if active { "Query" } else { "Sleep" }.into()),
                Some(since.elapsed().unwrap_or_default().as_secs().to_string()),
                Some(a.protocol.to_string()),
                info,
            ]);
        }
        rows.sort_by_key(|r| r[0].as_deref().and_then(|v| v.parse::<u32>().ok()));
        rows
    }

    /// Threads connected, those that run a statement, and questions asked:
    /// the server's, or under a tenancy policy its own database's for a
    /// session that does not administer the server (the others' are how busy
    /// other customers are).
    fn activity(&self) -> (u64, u64, u64) {
        if !crate::core::policy_hooks::installed()
            || crate::core::policy_hooks::tenancy().is_process_admin(&self.context())
        {
            let running = super::registry().lock().values().filter(|r| r.query.lock().is_some()).count();
            return (
                self.shared.active.load(Ordering::Relaxed) as u64,
                running as u64,
                self.shared.questions.load(Ordering::Relaxed),
            );
        }
        let mine = self.session_database();
        let (mut threads, mut running) = (0, 0);
        for r in super::registry().lock().values().filter(|r| r.database.lock().as_str() == mine) {
            threads += 1;
            running += u64::from(r.query.lock().is_some());
        }
        (threads, running, self.questions.load(Ordering::Relaxed))
    }

    /// The port `@@port` names: this listener's, or to a customer of a shared
    /// server MySQL's own, which it came to. Where the server behind it
    /// listens is the operator's to know.
    fn shown_port(&self) -> u16 {
        if crate::core::policy_hooks::installed()
            && !crate::core::policy_hooks::tenancy().is_process_admin(&self.context())
        {
            return 3306;
        }
        self.shared.config.tcp.as_ref().map(|t| t.1).unwrap_or(0)
    }

    fn deprecate_eof(&self) -> bool {
        self.caps & CLIENT_DEPRECATE_EOF != 0
    }

    fn autocommit(&self) -> bool {
        self.vars
            .get("autocommit")
            .map(|v| *v != Value::Int(0))
            .unwrap_or(true)
    }

    /// Whether the client's transaction is open.
    fn in_transaction(&self) -> bool {
        match &self.away {
            Some(away) => away.in_block,
            None => self.bridge.as_ref().is_some_and(|b| b.in_block()),
        }
    }

    fn status(&self, more: bool) -> u16 {
        let mut s = 0u16;
        if self.in_transaction() {
            s |= results::STATUS_IN_TRANS;
        }
        if self.autocommit() {
            s |= results::STATUS_AUTOCOMMIT;
        }
        if more {
            s |= results::STATUS_MORE_RESULTS;
        }
        if self.mode().no_backslash_escapes {
            s |= results::STATUS_NO_BACKSLASH_ESCAPES;
        }
        s
    }

    fn bridge(&mut self) -> &mut PgBridge {
        self.bridge
            .as_mut()
            .expect("a session after authentication has a bridge")
    }

    /// Runs `read`, a pass over about `bytes` bytes of a client's text, as
    /// the statement it is part of ([`PgBridge::reading`]).
    fn reading<T>(&self, bytes: usize, read: impl FnOnce() -> Result<T, MyError>) -> Result<T, MyError> {
        match &self.bridge {
            Some(b) => b.reading(bytes, read).map_err(|n| results::error_from_engine(&n))?,
            None => read(),
        }
    }

    /// [`translate::translate`] under the statement's signal.
    fn translated(&self, sql: &[u8], tokens: Vec<Token>, placeholders: bool) -> Result<Forward, MyError> {
        self.reading(tokens.len() * 4, || translate::translate(sql, tokens, self, placeholders))
    }

    /// Sets a `@variable`. Where customers share the server, all of a
    /// session's together may take [`MOST_USER_VARS`].
    fn keep_user_var(&mut self, name: String, value: Value) -> Result<(), MyError> {
        if crate::core::policy_hooks::installed() && user_vars_full(&self.user_vars, &name, &value) {
            return Err(MyError::new(1038, "HY001", "this session's user variables take all the memory they may: set some of them to NULL first"));
        }
        if crate::core::policy_hooks::installed() {
            let bytes = user_vars_with(&self.user_vars, &name, &value) as u64;
            let counted = match &mut self.vars_kept {
                Some(kept) => kept.resize(bytes),
                none => {
                    let database = self.bridge.as_ref().map_or("", |b| b.database_name.as_str());
                    self.kept.keep(database, bytes, false).map(|kept| *none = kept)
                }
            };
            counted.map_err(|full| MyError::new(1038, "HY001", full.message()))?;
        }
        self.user_vars.insert(name, value);
        Ok(())
    }

    /// The tokens of a client's text, refused when it nests too deep.
    fn tokens_of(&self, sql: &[u8]) -> Result<Vec<Token>, MyError> {
        let mode = self.mode();
        self.reading(sql.len(), || {
            match crate::core::stack_limit::refuse_nesting_by(sql, &[], |text, i| lex::skip(text, i, mode)) {
                Some((_, message)) => Err(MyError::new(1436, "HY000", message)),
                None => lex::lex(sql, mode)
                    .map_err(|e| MyError::syntax(format!("You have an error in your SQL syntax: {}", e.0))),
            }
        })
    }

    /// Opens the engine session on `database` (at login and at `USE`).
    async fn open(&mut self, database: &str) -> Result<(), MyError> {
        let mut parameters = HashMap::new();
        parameters.insert("database".to_string(), database.to_string());
        let options = BridgeOptions {
            login: self.login.clone(),
            limits: self.shared.config.limits,
            watch: self.peer_watch.clone(),
            parameters,
            lenient_booleans: true,
            implicit_assignment: true,
            room_given: false,
            port: Some("mysql"),
            end: Some(self.registered.end.clone()),
        };
        match PgBridge::open(self.shared.catalog.clone(), database, options).await {
            Ok(mut bridge) => {
                // What this database made of the login (its own role's
                // attributes), for this front end's own checks.
                self.login = bridge.login.clone();
                if let Some(old) = self.bridge.as_mut() {
                    bridge.go_on_from(old);
                }
                if let Some(old) = self.bridge.replace(bridge) {
                    old.terminate().await;
                }
                let port = self.shown_port();
                self.vars.insert("port".into(), Value::Int(port as i64));
                let b = self.bridge.as_ref().unwrap();
                *self.registered.cancel.lock() = Some((b.pid, b.key));
                *self.registered.database.lock() = database.to_string();
                self.io.receiving.of(database);
                self.questions = self.shared.questions_of(database);
                self.replay_settings().await
            }
            Err(OpenRefused::NoDatabase) => Err(MyError::new(
                1049,
                "42000",
                format!("Unknown database '{database}'"),
            )),
            Err(OpenRefused::Loading) => Err(MyError::new(
                1105,
                "HY000",
                format!(
                    "database '{database}' is being imported and is not ready for connections yet"
                ),
            )),
            Err(OpenRefused::Denied(why)) => Err(MyError::new(
                1044,
                "42000",
                format!("Access denied for user '{}' to database '{database}': {why}", self.user),
            )),
            // Its database's or its role's connection limit.
            Err(OpenRefused::Io(e)) if e.kind() == io::ErrorKind::ResourceBusy => {
                Err(MyError::new(1040, "08004", format!("Too many connections: {e}")))
            }
            Err(OpenRefused::Io(e)) => Err(MyError::new(1105, "HY000", e.to_string())),
        }
    }

    /// The session's settings, given to the engine session just opened.
    async fn replay_settings(&mut self) -> Result<(), MyError> {
        let mut replay = Vec::new();
        let mut limit = None;
        if let Some(Value::Str(level)) = self.vars.get("transaction_isolation")
            && let Some(words) = admin::isolation_words(level)
            && words != "READ COMMITTED"
        {
            replay.push(format!("SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL {words}"));
        }
        if let Some(Value::Str(zone)) = self.vars.get("time_zone")
            && !zone.eq_ignore_ascii_case("SYSTEM")
        {
            replay.push(time_zone_sql(zone));
        }
        if let Some(Value::Int(ms)) = self.vars.get("max_execution_time")
            && *ms > 0
        {
            // As the client set it: the database's own limit bounds each
            // statement, as it is when that starts.
            let ms = *ms as u64;
            replay.push(format!("SET statement_timeout = {ms}"));
            limit = Some(ms);
        }
        for sql in replay {
            if let Err(n) = self.silent(&sql).await {
                return Err(results::error_from_engine(&n));
            }
        }
        if limit.is_some() {
            self.bridge().limit_statements(limit);
        }
        let depth = self.recursion_depth();
        self.bridge().limit_recursion(depth).await.map_err(|n| results::error_from_engine(&n))
    }

    /// `cte_max_recursion_depth`: the levels a recursive CTE may fill, the
    /// first its non-recursive part's, which is how the engine counts too
    /// (`cte::RECURSION_PARAMETER`).
    fn recursion_depth(&self) -> u32 {
        match self.vars.get("cte_max_recursion_depth") {
            Some(Value::Int(n)) => (*n).clamp(0, i64::from(u32::MAX)) as u32,
            _ => 1000,
        }
    }

    /// The server stops: what MySQL says before it closes a connection, so a
    /// driver reports the shutdown and not a lost connection. A packet of its
    /// own, numbered from 0. The connection closes whether it is read or not.
    async fn say_goodbye(&mut self) -> io::Result<()> {
        self.io.seq = 0;
        results::write_err(&mut self.io, &MyError::new(1053, "08S01", "Server shutdown in progress"));
        let _ = tokio::time::timeout(std::time::Duration::from_secs(1), self.io.flush()).await;
        Ok(())
    }

    async fn command_loop(&mut self) -> io::Result<()> {
        let mut stopping = self.shared.stopping.subscribe();
        loop {
            // A stop leaves an open transaction its time (`MyServer::drain`).
            let in_block = self.bridge.as_ref().is_some_and(|b| b.in_block());
            let close_at = if in_block { super::CLOSING_ALL } else { super::CLOSING };
            let registered = self.registered.clone();
            let packet = tokio::select! {
                biased;
                _ = registered.end.wait() => return Ok(()),
                p = self.io.read_command() => match p {
                    Ok(p) => p,
                    Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(()),
                    Err(e) => return Err(e),
                },
                // The value is let go here: its guard must not be held while the
                // client is told.
                _ = async { let _ = stopping.wait_for(|s| *s >= close_at).await; } => return self.say_goodbye().await,
            };
            let Some(&command) = packet.first() else {
                continue;
            };
            let body = &packet[1..];
            self.shared.questions.fetch_add(1, Ordering::Relaxed);
            self.questions.fetch_add(1, Ordering::Relaxed);
            match command {
                0x01 => return Ok(()),
                0x02 => {
                    let db = String::from_utf8_lossy(body).into_owned();
                    self.use_database(&db, false).await;
                }
                0x03 => {
                    // More than SHOW PROCESSLIST shows, so what decides its
                    // masking (`process_info`) is there to be read.
                    *self.registered.query.lock() =
                        Some(String::from_utf8_lossy(&body[..body.len().min(1024)]).into_owned());
                    self.com_query(body).await?;
                    *self.registered.query.lock() = None;
                }
                0x04 => {
                    // COM_FIELD_LIST (deprecated): no fields.
                    self.end_of_rows(false);
                }
                0x09 => {
                    let (threads, _, questions) = self.activity();
                    let text = format!(
                        "Uptime: {}  Threads: {}  Questions: {}  Slow queries: 0  Opens: 0  Flush tables: 0  Open tables: 0  Queries per second avg: 0.000",
                        self.shared.started.elapsed().as_secs(),
                        threads,
                        questions
                    );
                    self.io.packet(text.as_bytes());
                }
                0x0e | 0x0d => self.ok(0, 0, ""),
                0x0c => {
                    let id = Reader::new(body).u32().unwrap_or(0);
                    match self.kill(id, false) {
                        Ok(()) => self.ok(0, 0, ""),
                        Err(e) => self.err(&e),
                    }
                }
                0x11 => self.err(&MyError::unsupported(
                    "COM_CHANGE_USER (open a new connection)",
                )),
                0x16 => self.com_prepare(body).await?,
                0x17 => self.com_execute(body).await?,
                0x18 => {
                    // COM_STMT_SEND_LONG_DATA: no answer.
                    let mut r = Reader::new(body);
                    if let (Ok(id), Ok(param)) = (r.u32(), r.u16()) {
                        let data = r.rest().to_vec();
                        let database = self.bridge.as_ref().map_or("", |b| b.database_name.as_str());
                        if let Some(p) = self.statements.get_mut(&id) {
                            // Bounded: the pieces are kept until the
                            // statement runs, and nothing else limits how
                            // many a client sends.
                            let held: usize = p.long_data.values().map(Vec::len).sum();
                            let bytes = held + data.len();
                            let place = bytes <= 1 << 30
                                && match &mut p.long_kept {
                                    Some(kept) => kept.resize(bytes as u64).is_ok(),
                                    none => self.kept.keep(database, bytes as u64, false).map(|kept| *none = kept).is_ok(),
                                };
                            if place {
                                p.long_data
                                    .entry(param)
                                    .or_default()
                                    .extend_from_slice(&data);
                            } else {
                                // This command has no answer to carry an
                                // error, and binding part of a value would be
                                // a silent wrong one: the statement goes, and
                                // its execute says it is unknown.
                                let gone = self.statements.remove(&id);
                                if let Some(name) = gone.and_then(|p| p.engine_name) {
                                    let b = self.bridge();
                                    b.close(b'S', &name);
                                    b.sync();
                                    let _ = self.drain_to_ready().await;
                                }
                            }
                        }
                    }
                    continue;
                }
                0x19 => {
                    // COM_STMT_CLOSE: no answer.
                    let id = Reader::new(body).u32().unwrap_or(0);
                    self.cursors.remove(&id);
                    if let Some(p) = self.statements.remove(&id) {
                        if let Some(name) = p.engine_name {
                            let b = self.bridge();
                            b.close(b'S', &name);
                            b.sync();
                            let _ = self.drain_to_ready().await;
                        }
                    }
                    continue;
                }
                0x1a => {
                    let id = Reader::new(body).u32().unwrap_or(0);
                    self.cursors.remove(&id);
                    match self.statements.get_mut(&id) {
                        Some(p) => {
                            p.long_data.clear();
                            p.long_kept = None;
                            self.ok(0, 0, "");
                        }
                        None => self.err(&MyError::new(1243, "HY000", format!("Unknown prepared statement handler ({id}) given to mysqld_stmt_reset"))),
                    }
                }
                0x1b => {
                    // COM_SET_OPTION: multi-statements on (0) or off (1).
                    match Reader::new(body).u16().unwrap_or(0) {
                        0 => self.caps |= CLIENT_MULTI_STATEMENTS,
                        _ => self.caps &= !CLIENT_MULTI_STATEMENTS,
                    }
                    self.end_of_rows(false);
                }
                0x1c => self.com_fetch(body).await?,
                0x1f => {
                    self.reset_connection().await;
                    self.ok(0, 0, "");
                }
                other => self.err(&MyError::new(
                    1047,
                    "08S01",
                    format!("Unknown command {other:#04x}"),
                )),
            }
            self.io.flush().await?;
        }
    }

    /// `net_write_timeout`: how long the client may leave a write waiting
    /// before its connection ends, as MySQL's; and no longer than a statement
    /// may take, whatever the client has set.
    fn limit_writes(&mut self) {
        let asked = match self.vars.get("net_write_timeout") {
            Some(Value::Int(s)) => std::time::Duration::from_secs((*s).max(1) as u64),
            _ => std::time::Duration::from_secs(60),
        };
        let most = self.bridge.as_ref().and_then(|b| b.longest_write());
        self.io.write_limit = Some(most.map_or(asked, |m| m.min(asked)));
    }

    fn ok(&mut self, affected: u64, insert_id: u64, info: &str) {
        let status = self.status(false);
        let warnings = self.warnings.len() as u16;
        results::write_ok(
            &mut self.io,
            affected,
            insert_id,
            status,
            warnings,
            info,
            false,
        );
    }

    fn err(&mut self, error: &MyError) {
        // Whatever failed because the connection was ended says so.
        if self.registered.end.is_ended() {
            let ended = MyError::new(1317, "70100", "Query execution was interrupted: the connection was killed");
            self.last_error = Some(ended.clone());
            results::write_err(&mut self.io, &ended);
            return;
        }
        self.last_error = Some(error.clone());
        results::write_err(&mut self.io, error);
    }

    /// The packet that ends a result set (or a column list).
    fn end_of_rows(&mut self, more: bool) {
        let status = self.status(more);
        let warnings = self.warnings.len() as u16;
        if self.deprecate_eof() {
            results::write_ok(&mut self.io, 0, 0, status, warnings, "", true);
        } else {
            results::write_eof(&mut self.io, status, warnings);
        }
    }

    async fn reset_connection(&mut self) {
        if self.bridge.as_ref().is_some_and(|b| b.in_block()) {
            let _ = self.silent("ROLLBACK").await;
        }
        self.drop_temp_tables().await;
        let names: Vec<String> = self
            .statements
            .drain()
            .filter_map(|(_, p)| p.engine_name)
            .collect();
        for name in names {
            let b = self.bridge();
            b.close(b'S', &name);
        }
        self.bridge().sync();
        let _ = self.drain_to_ready().await;
        let tls = self.io.stream.is_secure();
        let port = self.shown_port();
        let limit = self.shared.config.limits.max_connections;
        self.vars = admin::initial_variables(tls, port, limit);
        self.limit_writes();
        self.user_vars.clear();
        self.vars_kept = None;
        self.sql_prepared.clear();
        self.warnings.clear();
        self.deferred_fks.clear();
        self.next_isolation = None;
        self.next_read_only = None;
        let done = self.silent("RESET ALL").await.is_ok();
        self.bridge().settings_reset(done, "mysql");
        let _ = self.bridge().tell_the_cluster().await;
        self.bridge().limit_statements(None);
    }

    /// `USE db`; whether it succeeded.
    async fn use_database(&mut self, db: &str, more: bool) -> bool {
        // The database already open: nothing to switch, in a transaction too
        // (mysqldump --single-transaction sends it there).
        if self.bridge.as_ref().is_some_and(|b| b.database_name == db) {
            self.ok_more(more);
            return true;
        }
        if !self.knows_database(db) {
            self.err(&super::databases::unknown(db));
            return false;
        }
        if self.bridge.as_ref().is_some_and(|b| b.in_block()) {
            // MySQL keeps the transaction across USE; a session here belongs
            // to one database, so the switch would end it.
            self.err(&MyError::new(
                1105,
                "HY000",
                "USE of another database inside a transaction is not supported: COMMIT or ROLLBACK first",
            ));
            return false;
        }
        // Prepared statements belong to the old session.
        self.statements.clear();
        let opened = self.open(db).await;
        self.temp_tables_here();
        match opened {
            Ok(()) => {
                self.names.clear();
                self.names_read = None;
                self.ok_more(more);
                true
            }
            Err(e) => {
                self.err(&e);
                false
            }
        }
    }

    /// Ends the session `pid` of another protocol, or what it runs, as its
    /// `pg_terminate_backend` and `pg_cancel_backend` do.
    fn kill_session(&self, pid: u32, query_only: bool) -> Result<(), MyError> {
        use crate::pgwire::proxied::reaches;
        let unknown = || MyError::new(1094, "HY000", format!("Unknown thread id: {pid}"));
        let target = i32::try_from(pid)
            .ok()
            .and_then(crate::core::cancel::session_by_pid)
            .filter(|s| !s.is_terminated())
            .ok_or_else(unknown)?;
        let (user, database, protocol) = {
            let a = target.activity.lock().unwrap_or_else(|e| e.into_inner());
            (a.user.clone(), a.database.clone(), a.protocol)
        };
        // A MySQL client is known by its connection's number alone.
        if protocol == "mysql" {
            return Err(unknown());
        }
        let me = self.context();
        if !reaches(&me, &user, &database) {
            if !crate::core::policy_hooks::tenancy().may_see_database(&me, &database) {
                return Err(unknown());
            }
            return Err(MyError::new(1095, "HY000", format!("You are not owner of thread {pid}")));
        }
        if query_only {
            target.flag_current(crate::core::cancel::CancelReason::UserRequest);
        } else {
            log::info!("session {pid} ({user}@{database}) ended by {}@{}", me.role, me.database);
            target.terminate();
        }
        Ok(())
    }

    fn kill(&mut self, id: u32, query_only: bool) -> Result<(), MyError> {
        let target = super::registry().lock().get(&id).cloned();
        let Some(target) = target else {
            return self.kill_session(id, query_only);
        };
        if !self.reaches(&target) {
            // A thread of a database this session is not told of is no
            // thread.
            let hidden = !crate::core::policy_hooks::tenancy()
                .may_see_database(&self.context(), target.database.lock().as_str());
            if hidden {
                return Err(MyError::new(
                    1094,
                    "HY000",
                    format!("Unknown thread id: {id}"),
                ));
            }
            return Err(MyError::new(
                1095,
                "HY000",
                format!("You are not owner of thread {id}"),
            ));
        }
        if let Some((pid, key)) = *target.cancel.lock() {
            crate::pgwire::proxied::cancel(pid, key);
        }
        if !query_only {
            target.end.end();
        }
        Ok(())
    }

    // -----------------------------------------------------------------------
    // Running statements on the engine
    // -----------------------------------------------------------------------

    /// Reads to ReadyForQuery, discarding.
    async fn drain_to_ready(&mut self) -> io::Result<()> {
        loop {
            if self.bridge().next().await?.tag == b'Z' {
                return Ok(());
            }
        }
    }

    /// Runs a statement whose answer is not the client's; its error, if any.
    async fn silent(&mut self, sql: &str) -> Result<String, PgNotice> {
        self.silent_as(sql, false).await
    }

    /// [`Self::silent`] for this front end's own statement on its catalogue
    /// (`__rdb_routines`, `__rdb_mysql_on_update`), which the session's
    /// catalogue guard lets through (`PgBridge::system_query`). Never for a
    /// client's text.
    async fn silent_system(&mut self, sql: &str) -> Result<String, PgNotice> {
        self.silent_as(sql, true).await
    }

    async fn silent_as(&mut self, sql: &str, system: bool) -> Result<String, PgNotice> {
        let b = self.bridge();
        if system {
            b.system_query(sql);
        } else {
            b.query(sql);
        }
        let mut error = None;
        let mut tag = String::new();
        loop {
            let frame = match b.next().await {
                Ok(f) => f,
                // The session ended after its error, which says why.
                Err(_) if error.is_some() => break,
                Err(e) => {
                    return Err(PgNotice {
                        code: "08006".into(),
                        message: e.to_string(),
                        ..Default::default()
                    });
                }
            };
            match frame.tag {
                b'E' if error.is_none() => error = Some(PgNotice::parse(frame.body)),
                b'C' => {
                    tag =
                        String::from_utf8_lossy(frame.body.strip_suffix(&[0]).unwrap_or(frame.body))
                            .into_owned()
                }
                b'Z' => break,
                _ => {}
            }
        }
        match error {
            Some(e) => Err(e),
            None => Ok(tag),
        }
    }

    /// Before a statement with a `*` is translated: the columns declared
    /// with capitals (`translate::NAMES_TABLE`), which `SELECT *` names as
    /// declared. Kept while fresh; DDL here makes them stale.
    async fn load_names(&mut self, tokens: &[Token]) {
        const NAMES_TTL: std::time::Duration = std::time::Duration::from_secs(5);
        let head = tokens.first().and_then(|t| t.upper()).unwrap_or_default();
        if matches!(head.as_str(), "CREATE" | "ALTER" | "DROP" | "RENAME" | "TRUNCATE") {
            self.names_read = None;
            return;
        }
        // Spellings are read for a `*` and for STATISTICS, which shows an
        // index's declared name.
        if !tokens.iter().any(|t| {
            t.is_op("*")
                || t.ident().is_some_and(|w| {
                    ["statistics", "key_column_usage", "referential_constraints"].iter().any(|v| w.eq_ignore_ascii_case(v))
                })
        }) {
            return;
        }
        let database = self.database_name().to_string();
        if !self.bridge().database.has_table(translate::NAMES_TABLE) {
            self.names.clear();
            self.names_read = None;
            return;
        }
        if self.names_read.as_ref().is_some_and(|(d, at)| *d == database && at.elapsed() < NAMES_TTL) {
            return;
        }
        let guard = self.bridge().in_block();
        if guard {
            let _ = self.silent("SAVEPOINT rdb_mysql_names").await;
        }
        let read = self.fetch_system(&format!("SELECT tbl, col, shown FROM {}", translate::NAMES_TABLE)).await;
        if guard {
            if read.is_err() {
                let _ = self.silent("ROLLBACK TO SAVEPOINT rdb_mysql_names").await;
            }
            let _ = self.silent("RELEASE SAVEPOINT rdb_mysql_names").await;
        }
        self.names.clear();
        if let Ok((_, rows)) = read {
            for row in rows {
                if let (Some(Some(t)), Some(Some(c)), Some(Some(shown))) = (row.first(), row.get(1), row.get(2)) {
                    self.names.entry(t.clone()).or_default().insert(c.clone(), shown.clone());
                }
            }
            self.names_read = Some((database, std::time::Instant::now()));
        }
    }

    /// Before a write is translated: the tables' ON UPDATE CURRENT_TIMESTAMP
    /// columns, when any are recorded.
    async fn load_on_update(&mut self, tokens: &[Token]) {
        self.on_update.clear();
        let head = tokens.first().and_then(|t| t.upper()).unwrap_or_default();
        if !matches!(head.as_str(), "UPDATE" | "INSERT" | "REPLACE") && translate::write_behind_with(tokens).is_none() {
            return;
        }
        if !self.bridge().database.has_table(translate::ON_UPDATE_TABLE) {
            return;
        }
        let guard = self.bridge().in_block();
        if guard {
            let _ = self.silent("SAVEPOINT rdb_mysql_meta").await;
        }
        let read = self
            .fetch_system(&format!(
                "SELECT tbl, col FROM {}",
                translate::ON_UPDATE_TABLE
            ))
            .await;
        if guard {
            if read.is_err() {
                let _ = self.silent("ROLLBACK TO SAVEPOINT rdb_mysql_meta").await;
            }
            let _ = self.silent("RELEASE SAVEPOINT rdb_mysql_meta").await;
        }
        if let Ok((_, rows)) = read {
            for row in rows {
                if let (Some(Some(t)), Some(Some(c))) = (row.first(), row.get(1)) {
                    self.on_update.entry(t.clone()).or_default().push(c.clone());
                }
            }
        }
    }

    /// `AUTO_INCREMENT = n` of a CREATE or ALTER TABLE: the next id is `n`,
    /// or one past the largest there is when that is more, as in InnoDB.
    async fn set_auto_increment(&mut self, table: &str, next: u64) -> Result<(), PgNotice> {
        let database = self.bridge().database.clone();
        let Some(column) = translate::auto_increment_column(&database, table) else { return Ok(()) };
        let lit = |s: &str| crate::sqlcompat::string_sql(s.as_bytes());
        // `pg_get_serial_sequence` reads its first argument as a name is
        // written, a quoted one in its quotes.
        let named = crate::sqlcompat::ident_sql(table);
        let (_, rows) = self.fetch(&format!("SELECT pg_get_serial_sequence({}, {})", lit(&named), lit(&column))).await?;
        let Some(Some(sequence)) = rows.first().and_then(|r| r.first()).cloned() else { return Ok(()) };
        let (_, rows) = self.fetch(&format!("SELECT max({}) FROM {named}", crate::sqlcompat::ident_sql(&column))).await?;
        let largest = rows
            .first()
            .and_then(|r| r.first())
            .cloned()
            .flatten()
            .and_then(|m| m.parse::<i64>().ok())
            .unwrap_or(0);
        let next = i64::try_from(next).unwrap_or(i64::MAX).max(largest.saturating_add(1)).max(1);
        self.silent(&format!("SELECT setval({}, {next}, false)", lit(&sequence))).await.map(|_| ())
    }

    /// Moves `table`'s AUTO_INCREMENT counter past the column's largest
    /// value, after an insert that gave the column values itself: MySQL's
    /// counter does; the engine's sequence would hand out a taken one next.
    /// The value is this front end's to read, whatever the login may.
    async fn advance_auto_increment(&mut self, table: &str, column: &str) {
        let lit = |s: &str| crate::sqlcompat::string_sql(s.as_bytes());
        let Ok((_, rows)) = self.fetch(&format!("SELECT pg_get_serial_sequence({}, {})", lit(table), lit(column))).await else {
            return;
        };
        let Some(Some(sequence)) = rows.first().and_then(|r| r.first()).cloned() else { return };
        let Ok((_, rows)) = self
            .fetch_system(&format!("SELECT max({}) FROM {}", crate::sqlcompat::ident_sql(column), crate::sqlcompat::ident_sql(table)))
            .await
        else {
            return;
        };
        let Some(max) = rows.first().and_then(|r| r.first()).cloned().flatten().and_then(|m| m.parse::<i128>().ok()) else {
            return;
        };
        // As the SQL Server front end's identity: `nextval` takes one value
        // (a gap, as MySQL leaves too), then the counter is set to the
        // larger of it and the column's maximum.
        let Ok((_, rows)) = self.fetch(&format!("SELECT nextval({})", lit(&sequence))).await else { return };
        let Some(next) = rows.first().and_then(|r| r.first()).cloned().flatten().and_then(|m| m.parse::<i128>().ok()) else {
            return;
        };
        if let Err(e) = self.silent(&format!("SELECT setval({}, {})", lit(&sequence), max.max(next))).await {
            log::warn!("MySQL session: could not move the AUTO_INCREMENT of {table}.{column} past {max}: {}", e.message);
        }
    }

    /// Runs a query whose rows are for this session (SHOW, SET's values),
    /// as text.
    async fn fetch(
        &mut self,
        sql: &str,
    ) -> Result<(Vec<PgField>, Vec<Vec<Option<String>>>), PgNotice> {
        self.fetch_as(sql, false).await
    }

    /// [`Self::fetch`] for this front end's own read, of its catalogue or for
    /// a counter, which no login's rights are asked for; see
    /// [`Self::silent_system`].
    async fn fetch_system(
        &mut self,
        sql: &str,
    ) -> Result<(Vec<PgField>, Vec<Vec<Option<String>>>), PgNotice> {
        self.fetch_as(sql, true).await
    }

    async fn fetch_as(
        &mut self,
        sql: &str,
        system: bool,
    ) -> Result<(Vec<PgField>, Vec<Vec<Option<String>>>), PgNotice> {
        let b = self.bridge();
        if system {
            b.system_query(sql);
        } else {
            b.query(sql);
        }
        let mut error = None;
        let mut fields = Vec::new();
        let mut rows = Vec::new();
        let mut kept = crate::pgwire::proxied::KeptRows::default();
        loop {
            let frame = match b.next().await {
                Ok(f) => f,
                Err(_) if error.is_some() => break,
                Err(e) => {
                    return Err(PgNotice { code: "08006".into(), message: e.to_string(), ..Default::default() });
                }
            };
            match frame.tag {
                b'E' if error.is_none() => error = Some(PgNotice::parse(frame.body)),
                b'T' => fields = parse_row_description(frame.body).unwrap_or_default(),
                b'D' if error.is_some() => {}
                b'D' => {
                    if let Ok(cells) = data_row_cells(frame.body) {
                        if let Err(full) = kept.keep(frame.body.len(), cells.len()) {
                            rows = Vec::new();
                            error = Some(full);
                            continue;
                        }
                        rows.push(
                            cells
                                .iter()
                                .map(|c| c.map(|v| String::from_utf8_lossy(v).into_owned()))
                                .collect(),
                        );
                    }
                }
                b'Z' => break,
                _ => {}
            }
        }
        match error {
            Some(e) => Err(e),
            None => Ok((fields, rows)),
        }
    }

    /// Sends one request and reads its answer, streaming any rows to the
    /// client (or capturing them, for an insert's ids).
    async fn exchange(
        &mut self,
        request: Request<'_>,
        rows_mode: Rows,
        capture: bool,
        more: bool,
    ) -> io::Result<Outcome> {
        let deprecate_eof = self.deprecate_eof();
        let schema = self.database_name().to_string();
        {
            let b = self.bridge.as_mut().unwrap();
            match &request {
                Request::Simple(sql) => b.query(sql),
                Request::Bound { statement, params } => {
                    let refs: Vec<(i16, Option<&[u8]>)> =
                        params.iter().map(|(f, v)| (*f, v.as_deref())).collect();
                    b.bind("", statement, &refs, &[0]);
                    b.describe(b'P', "");
                    b.execute("", 0);
                    b.sync();
                }
            }
        }
        let mut columns: Option<Vec<MyColumn>> = None;
        // For a header written before rows that came undescribed: taken now,
        // as a row being read holds the connection.
        let header_status = self.status(more);
        let mut count = 0u64;
        let mut first_id: Option<u64> = None;
        let mut error: Option<PgNotice> = None;
        let mut tag: Option<String> = None;
        let mut encode_error: Option<String> = None;
        loop {
            let b = self.bridge.as_mut().unwrap();
            let frame = match b.next().await {
                Err(_) if error.is_some() => break,
                read => read?,
            };
            match frame.tag {
                b'T' => {
                    let fields = parse_row_description(frame.body)?;
                    let cols: Vec<MyColumn> = self.describe_fields(&fields);
                    if !capture {
                        let at = self.io.begin();
                        put_lenenc_int(self.io.buf(), cols.len() as u64);
                        self.io.end(at);
                        for c in &cols {
                            results::write_column(&mut self.io, &schema, c);
                        }
                        if !deprecate_eof {
                            let status = self.status(more);
                            results::write_eof(&mut self.io, status, 0);
                        }
                    }
                    columns = Some(cols);
                }
                b'n' => {
                    // NoData: a portal without rows.
                }
                b'D' => {
                    let cells = data_row_cells(frame.body)?;
                    count += 1;
                    if capture {
                        if first_id.is_none() {
                            first_id = cells
                                .first()
                                .copied()
                                .flatten()
                                .and_then(|v| std::str::from_utf8(v).ok()?.parse().ok());
                        }
                        continue;
                    }
                    // Rows with no description before them (a portal
                    // described as NoData that then ran): a header of text
                    // columns first, one per cell. Without one the rows went
                    // out bare, the client read the first as an OK packet,
                    // and every later answer on the connection was the
                    // previous statement's (protocheck's cache run).
                    if columns.is_none() {
                        log::warn!("mysql: rows arrived with no row description; sent as text columns");
                        let cols: Vec<MyColumn> =
                            (0..cells.len()).map(|_| MyColumn::text("?column?")).collect();
                        let at = self.io.begin();
                        put_lenenc_int(self.io.buf(), cols.len() as u64);
                        self.io.end(at);
                        for c in &cols {
                            results::write_column(&mut self.io, &schema, c);
                        }
                        if !deprecate_eof {
                            results::write_eof(&mut self.io, header_status, 0);
                        }
                        columns = Some(cols);
                    }
                    let cols = columns.as_deref().unwrap_or(&[]);
                    match rows_mode {
                        Rows::Text => results::write_text_row(&mut self.io, cols, &cells),
                        Rows::Binary => {
                            if encode_error.is_none() {
                                if let Err(e) =
                                    results::write_binary_row(&mut self.io, cols, &cells)
                                {
                                    encode_error = Some(e);
                                }
                            }
                        }
                    }
                    if self.io.pending() > 64 * 1024 {
                        drop(cells);
                        self.limit_writes();
                        self.io.flush().await?;
                    }
                }
                b'C' => {
                    tag = Some(
                        String::from_utf8_lossy(
                            frame.body.strip_suffix(&[0]).unwrap_or(frame.body),
                        )
                        .into_owned(),
                    );
                }
                b'I' => tag = Some(String::new()),
                b'E' if error.is_none() => error = Some(PgNotice::parse(frame.body)),
                b'N' => {
                    let n = PgNotice::parse(frame.body);
                    self.warnings.push(("Warning".into(), 1105, n.message));
                }
                b'Z' => break,
                _ => {}
            }
        }
        if let Some(e) = error {
            return Ok(Outcome::Failed(e));
        }
        if let Some(e) = encode_error {
            return Ok(Outcome::Failed(PgNotice {
                code: "XX000".into(),
                message: e,
                ..Default::default()
            }));
        }
        if columns.is_some() && !capture {
            return Ok(Outcome::Rows { count });
        }
        Ok(Outcome::Done {
            tag: tag.unwrap_or_default(),
            insert_id: first_id,
            returned: count,
        })
    }

    /// The statement that opens a transaction, with what `SET TRANSACTION`
    /// asked of the next one.
    fn begin_sql(&mut self, read_only: Option<bool>, isolation: Option<String>) -> String {
        let mut sql = String::from("BEGIN");
        let level = isolation.or_else(|| self.next_isolation.take());
        self.block_isolation = level.clone();
        if let Some(level) = level {
            sql.push_str(" ISOLATION LEVEL ");
            sql.push_str(&level);
        }
        match read_only.or_else(|| self.next_read_only.take()) {
            Some(true) => sql.push_str(" READ ONLY"),
            Some(false) => sql.push_str(" READ WRITE"),
            None => {}
        }
        sql
    }

    /// Leaves out the id that an `INSERT … ON DUPLICATE KEY UPDATE` or a
    /// REPLACE would report, where the login may not read that column: it may
    /// be the id of a row that was there. MySQL runs the statement with
    /// INSERT and UPDATE alone.
    async fn leave_out_id(&mut self, forward: &mut Forward) {
        let Kind::Insert { auto: Some(column), changes: Some(table), .. } = &forward.kind else { return };
        // A temporary table is this session's own.
        if self.temp_tables.values().any(|held| held == table) {
            return;
        }
        let Some((database, user)) =
            self.bridge.as_ref().filter(|b| !b.login.superuser).map(|b| (b.database.clone(), b.login.user.clone()))
        else {
            return;
        };
        use crate::sqlcompat::ident_sql;
        let read = format!("SELECT {} FROM {}", ident_sql(column), ident_sql(table));
        let refused = crate::pgwire::privilege_statements::check_role(&database, &user, None, &read);
        if Box::pin(refused).await.is_some() {
            forward.without_id();
        }
    }

    /// Runs a translated statement and answers the client. Whether it
    /// succeeded.
    async fn forward(
        &mut self,
        forward: Forward,
        more: bool,
        rows_mode: Rows,
        bound: Option<(&str, Vec<(i16, Option<Vec<u8>>)>)>,
    ) -> io::Result<bool> {
        let ddl = forward.kind == Kind::Ddl;
        if ddl {
            self.origins.forget();
        }
        // A failed block (which only an internal failure leaves) is ended
        // before anything else runs in it.
        if self.bridge().status == b'E' {
            log::warn!(
                "MySQL session {}: a failed transaction was found open; rolling it back",
                self.conn_id
            );
            let _ = self.silent("ROLLBACK").await;
        }
        if ddl && self.bridge().in_block() {
            if let Err(e) = self.silent("COMMIT").await {
                self.err(&results::error_from_engine(&e));
                return Ok(false);
            }
        }
        if !ddl && !self.autocommit() && !self.bridge().in_block() {
            let begin = self.begin_sql(None, None);
            if let Err(e) = self.silent(&begin).await {
                self.err(&results::error_from_engine(&e));
                return Ok(false);
            }
        }
        let guarded = !ddl && self.bridge().in_block();
        // A write answered by several statements (an UPDATE over a LEFT
        // JOIN, a DELETE from several tables) is one statement to the
        // client: under autocommit it runs in a transaction of its own, so a
        // failure part way leaves nothing done.
        let own_block = !ddl
            && !guarded
            && bound.is_none()
            && forward.kind == Kind::Write
            && forward.statements.iter().filter(|s| !s.is_empty()).count() > 1;
        if own_block {
            if let Err(e) = self.silent("BEGIN").await {
                self.err(&results::error_from_engine(&e));
                return Ok(false);
            }
        }
        if guarded {
            if let Err(e) = self
                .silent(&format!("SAVEPOINT {STATEMENT_SAVEPOINT}"))
                .await
            {
                self.err(&results::error_from_engine(&e));
                return Ok(false);
            }
        }

        // `IF NOT EXISTS` over a relation that is there, maybe another login's,
        // makes nothing, so nothing is recorded of it. Asked by the name it is
        // kept by, which the translation does not know, and of a view too.
        let mut records = !forward.system.is_empty();
        if records && let Some(sql) = forward.statements.first() {
            use crate::core::rql::views::{self, TableDdl};
            let kept = crate::core::sql_scan::spaced_identifiers(sql);
            if let Some(TableDdl::Create { name, if_not_exists: true }) = views::table_ddl(kept.as_deref().unwrap_or(sql)) {
                let database = self.bridge().database.clone();
                records = !database.has_table(&name) && matches!(Box::pin(views::lookup(&database, &name, None)).await, Ok(None));
            }
        }

        let capture = matches!(forward.kind, Kind::Insert { auto: Some(_), .. });
        let mut last: Option<Outcome> = None;
        let mut affected_total = 0u64;
        match bound {
            Some((statement, params)) => {
                let outcome = self
                    .exchange(
                        Request::Bound { statement, params },
                        rows_mode,
                        capture,
                        more,
                    )
                    .await?;
                last = Some(outcome);
            }
            None => {
                for sql in forward.statements.iter().filter(|s| !s.is_empty()) {
                    let outcome = self
                        .exchange(Request::Simple(sql), rows_mode, capture, more)
                        .await?;
                    let failed = matches!(outcome, Outcome::Failed(_));
                    // Not a key table's `CREATE TABLE … AS` (`SELECT n`).
                    if let Outcome::Done { tag, .. } = &outcome
                        && !tag.starts_with("SELECT")
                    {
                        affected_total += tag_count(tag).unwrap_or(0);
                    }
                    last = Some(outcome);
                    if failed {
                        break;
                    }
                }
            }
        }
        // The DDL's record in this front end's catalogue, once the DDL has
        // run: the front end's own statements, past the session's guard.
        if records && !matches!(last, Some(Outcome::Failed(_))) {
            for sql in &forward.system {
                if let Some((table, next)) = super::declared::counter_of(sql) {
                    if let Err(notice) = self.set_auto_increment(table, next).await {
                        last = Some(Outcome::Failed(notice));
                        break;
                    }
                    continue;
                }
                if let Err(notice) = self.silent_system(sql).await {
                    last = Some(Outcome::Failed(notice));
                    break;
                }
            }
        }
        let outcome = last.unwrap_or(Outcome::Done {
            tag: String::new(),
            insert_id: None,
            returned: 0,
        });
        let outcome = match outcome {
            Outcome::Failed(notice) if own_block => {
                let _ = self.silent("ROLLBACK").await;
                Outcome::Failed(notice)
            }
            done if own_block => match self.silent("COMMIT").await {
                Ok(_) => done,
                Err(notice) => Outcome::Failed(notice),
            },
            other => other,
        };

        match outcome {
            Outcome::Failed(notice) => {
                if guarded {
                    if notice.code == "40001" || notice.code == "40P01" {
                        let _ = self.silent("ROLLBACK").await;
                    } else {
                        let _ = self
                            .silent(&format!("ROLLBACK TO SAVEPOINT {STATEMENT_SAVEPOINT}"))
                            .await;
                        let _ = self
                            .silent(&format!("RELEASE SAVEPOINT {STATEMENT_SAVEPOINT}"))
                            .await;
                    }
                }
                let mut error = results::error_from_engine(&notice);
                // ER_BAD_TABLE_ERROR: what a DROP names is unknown, not missing.
                let drops = |s: &String| {
                    let mut words = s.split_ascii_whitespace();
                    words.next().is_some_and(|w| w.eq_ignore_ascii_case("DROP"))
                        && words.next().is_some_and(|w| w.eq_ignore_ascii_case("TABLE") || w.eq_ignore_ascii_case("VIEW"))
                };
                if ddl && notice.code == "42P01" && forward.statements.iter().any(drops) {
                    error.code = 1051;
                }
                self.err(&error);
                Ok(false)
            }
            Outcome::Rows { count } => {
                if guarded {
                    let _ = self
                        .silent(&format!("RELEASE SAVEPOINT {STATEMENT_SAVEPOINT}"))
                        .await;
                }
                self.found_rows = count;
                if let Some(q) = &forward.found_rows {
                    if let Ok((_, rows)) = self.fetch(q).await {
                        self.found_rows = rows
                            .first()
                            .and_then(|r| r.first().cloned().flatten())
                            .and_then(|v| v.parse().ok())
                            .unwrap_or(count);
                    }
                }
                self.row_count = -1;
                self.end_of_rows(more);
                Ok(true)
            }
            Outcome::Done {
                tag,
                insert_id,
                returned,
            } => {
                if guarded {
                    let _ = self
                        .silent(&format!("RELEASE SAVEPOINT {STATEMENT_SAVEPOINT}"))
                        .await;
                }
                if !forward.deferred.is_empty() {
                    let database = self.database_name().to_string();
                    self.deferred_fks.extend(forward.deferred.iter().map(|sql| (database.clone(), sql.clone())));
                }
                let affected = if capture {
                    returned
                } else if ddl {
                    0
                } else if forward.kind == Kind::Write && forward.statements.iter().filter(|s| !s.is_empty()).count() > 1 {
                    // A write answered by several statements (an UPDATE over
                    // a LEFT JOIN): the rows of all of them.
                    affected_total
                } else {
                    tag_count(&tag).unwrap_or(affected_total)
                };
                let mut reported_id = 0;
                if let Some(id) = insert_id_of(&forward.kind, insert_id) {
                    reported_id = id;
                    self.last_insert_id = id;
                }
                if let Kind::Insert { supplied: Some((table, column)), .. } = &forward.kind
                    && affected > 0
                {
                    self.advance_auto_increment(table, column).await;
                }
                self.row_count = affected as i64;
                let info = match &forward.kind {
                    Kind::Write if tag.starts_with("UPDATE") => format!(
                        "Rows matched: {affected}  Changed: {affected}  Warnings: {}",
                        self.warnings.len()
                    ),
                    Kind::Insert { .. } if affected > 1 => format!(
                        "Records: {affected}  Duplicates: 0  Warnings: {}",
                        self.warnings.len()
                    ),
                    _ => String::new(),
                };
                let status = self.status(more);
                let warnings = self.warnings.len() as u16;
                results::write_ok(
                    &mut self.io,
                    affected,
                    reported_id,
                    status,
                    warnings,
                    &info,
                    false,
                );
                Ok(true)
            }
        }
    }

    // -----------------------------------------------------------------------
    // COM_QUERY
    // -----------------------------------------------------------------------

    async fn com_query(&mut self, sql: &[u8]) -> io::Result<()> {
        let room = match room_to_read(self.bridge.as_ref().map_or("", |b| b.database.name.as_str()), sql, self.mode()).await {
            Ok(room) => room,
            Err(e) => {
                self.err(&e);
                return Ok(());
            }
        };
        let tokens = match self.tokens_of(sql) {
            Ok(t) => t,
            Err(e) => {
                self.err(&e);
                return Ok(());
            }
        };
        drop(room);
        let statements = super::routine::split(tokens);
        if statements.is_empty() {
            // Comments alone are an empty statement, answered OK (the mysql
            // client sends a dump's comments on their own); only a query
            // with nothing in it is an error.
            if sql.iter().all(|b| b.is_ascii_whitespace() || *b == b';') {
                self.err(&MyError::new(1065, "42000", "Query was empty"));
            } else {
                self.ok(0, 0, "");
            }
            return Ok(());
        }
        if statements.len() > 1 && self.caps & CLIENT_MULTI_STATEMENTS == 0 {
            self.err(&MyError::syntax(
                "You have an error in your SQL syntax: several statements were sent, and the client did not enable multi-statements",
            ));
            return Ok(());
        }
        let n = statements.len();
        for (k, tokens) in statements.into_iter().enumerate() {
            let more = k + 1 < n;
            if !self.statement(sql, tokens, more, Rows::Text).await? {
                break;
            }
            if self.io.pending() > 64 * 1024 {
                self.io.flush().await?;
            }
        }
        Ok(())
    }

    /// The database a statement is about, when that is not the open one.
    fn other_database(&self, tokens: &[Token]) -> Result<Option<String>, MyError> {
        super::databases::home(tokens, self.database_name(), &|name| self.knows_database(name))
    }

    /// Refuses a query that is read here (a cursor's, `SELECT … INTO`'s, a
    /// condition's or a SET's value) when it names another database: it
    /// would read this one's table of the name.
    fn own_database(&self, tokens: &[Token]) -> Result<(), MyError> {
        match self.other_database(tokens)? {
            None => Ok(()),
            Some(other) => Err(MyError::unsupported(format!("a value read from another database (`{other}`) here"))),
        }
    }

    /// One statement of a query; whether it succeeded. One that names another
    /// database's tables runs in that database.
    async fn statement(
        &mut self,
        sql: &[u8],
        tokens: Vec<Token>,
        more: bool,
        rows_mode: Rows,
    ) -> io::Result<bool> {
        match self.other_database(&tokens) {
            Ok(None) => self.statement_here(sql, tokens, more, rows_mode).await,
            Ok(Some(database)) => Box::pin(self.statement_in(&database, sql, tokens, more, rows_mode)).await,
            Err(e) => {
                self.err(&e);
                Ok(false)
            }
        }
    }

    /// A statement over the tables of `database`, run in a session of that
    /// database with this one's login and settings.
    async fn statement_in(
        &mut self,
        database: &str,
        sql: &[u8],
        tokens: Vec<Token>,
        more: bool,
        rows_mode: Rows,
    ) -> io::Result<bool> {
        if let Err(e) = self.may_leave(database, &tokens).await {
            self.err(&e);
            return Ok(false);
        }
        let home = match self.enter_database(database).await {
            Ok(home) => home,
            Err(e) => {
                self.err(&e);
                return Ok(false);
            }
        };
        let result = self.statement_here(sql, tokens, more, rows_mode).await;
        self.leave_database(home).await;
        result
    }

    /// Whether a statement may run in another database now. That is a
    /// transaction of its own there: a write inside this session's would be
    /// committed whatever becomes of this one, so it is refused; a DDL
    /// statement ends the open transaction, as it does in MySQL.
    async fn may_leave(&mut self, database: &str, tokens: &[Token]) -> Result<(), MyError> {
        let head = tokens.iter().find_map(|t| t.upper()).unwrap_or_default();
        if self.away.is_some() {
            return Err(MyError::unsupported(format!(
                "a procedure of one database over tables of another (`{database}`)"
            )));
        }
        if tokens.get(1).is_some_and(|t| t.is_word("TEMPORARY")) {
            return Err(MyError::unsupported("a TEMPORARY table in another database than the open one"));
        }
        if matches!(head.as_str(), "CREATE" | "ALTER" | "DROP" | "RENAME" | "TRUNCATE") {
            return self.implicit_commit().await;
        }
        if !self.in_transaction() && self.autocommit() {
            return Ok(());
        }
        let system = tokens.iter().any(|t| t.ident().is_some_and(super::databases::is_system));
        if matches!(head.as_str(), "SHOW" | "DESCRIBE" | "DESC" | "EXPLAIN") || (head == "SELECT" && system) {
            return Ok(());
        }
        // A plain read sees what is committed, as each statement of this
        // transaction does; not so above READ COMMITTED, whose snapshot is
        // this database's alone.
        let level = match &self.block_isolation {
            Some(level) if self.in_transaction() => level.clone(),
            _ => self.vars.get("transaction_isolation").and_then(|v| v.text()).unwrap_or_default().replace('-', " "),
        };
        let locks = tokens.iter().any(|t| t.is_word("FOR") || t.is_word("LOCK") || t.is_word("INTO"));
        if matches!(head.as_str(), "SELECT" | "WITH")
            && translate::write_behind_with(tokens).is_none()
            && !locks
            && matches!(level.to_ascii_uppercase().as_str(), "READ COMMITTED" | "READ UNCOMMITTED")
        {
            return Ok(());
        }
        Err(MyError::unsupported(format!(
            "a statement over another database (`{database}`) inside a transaction: COMMIT or ROLLBACK first, or USE {database}"
        )))
    }

    /// Puts a session of `database` in place of this one's, for one
    /// statement; [`Self::leave_database`] puts it back.
    async fn enter_database(&mut self, database: &str) -> Result<Home, MyError> {
        let watch = self.peer_watch.clone();
        let mut bridge = self.open_other(database, watch).await?;
        // A CALL's statement is a part of the CALL there too.
        if let Some(own) = self.bridge.as_mut() {
            bridge.go_on_from(own);
        }
        let away = Away { database: self.database_name().to_string(), in_block: self.in_transaction() };
        let login = std::mem::replace(&mut self.login, bridge.login.clone());
        *self.registered.cancel.lock() = Some((bridge.pid, bridge.key));
        let own = self.bridge.replace(bridge).expect("a session after authentication has a bridge");
        self.away = Some(away);
        let home = Home {
            bridge: own,
            login,
            names: std::mem::take(&mut self.names),
            names_read: self.names_read.take(),
            temp_tables: std::mem::take(&mut self.temp_tables),
        };
        if let Err(e) = self.replay_settings().await {
            self.leave_database(home).await;
            return Err(e);
        }
        Ok(home)
    }

    async fn leave_database(&mut self, mut home: Home) {
        if let Some(visited) = self.bridge.as_mut() {
            go_back_from(&mut home.bridge, visited);
        }
        *self.registered.cancel.lock() = Some((home.bridge.pid, home.bridge.key));
        let visited = self.bridge.replace(home.bridge);
        self.away = None;
        self.login = home.login;
        self.names = home.names;
        self.names_read = home.names_read;
        self.temp_tables = home.temp_tables;
        self.origins.forget();
        self.on_update.clear();
        self.columns_view = None;
        self.system_views.clear();
        if let Some(visited) = visited {
            visited.terminate().await;
        }
    }

    /// One statement, in the database that is open.
    async fn statement_here(
        &mut self,
        sql: &[u8],
        tokens: Vec<Token>,
        more: bool,
        rows_mode: Rows,
    ) -> io::Result<bool> {
        let temp = match self.bind_temp_tables(tokens) {
            Ok(t) => t,
            Err(e) => {
                self.err(&e);
                return Ok(false);
            }
        };
        if temp.noop {
            self.ok_more(more);
            return Ok(true);
        }
        let tokens = temp.tokens;
        if crate::sqlcompat::kw(&tokens, 0, "LOAD") && crate::sqlcompat::kw(&tokens, 1, "DATA") {
            return self.load_data(&tokens, more).await;
        }
        if let Some(r) = self.routine_statement(sql, &tokens, more, rows_mode).await {
            return r;
        }
        if let Some(r) = self.sql_prepared_statement(&tokens, more, rows_mode).await {
            return r;
        }
        // CREATE USER 'u'@'%' IDENTIFIED BY …, GRANT … ON db.* TO …, SET
        // PASSWORD: the engine's role statements (`accounts`).
        let database_name = self.database().name.clone();
        if let Some(account) = super::accounts::translate(&tokens, &database_name) {
            return match account {
                Err(e) => {
                    self.err(&e);
                    Ok(false)
                }
                Ok(statements) if statements.is_empty() => {
                    self.ok_more(more);
                    Ok(true)
                }
                Ok(statements) => {
                    let me = super::accounts::quote_ident(&self.user);
                    let statements =
                        statements.into_iter().map(|s| s.replace(super::accounts::SESSION_USER, &me)).collect();
                    let forward = super::translate::Forward {
                        statements,
                        kind: Kind::Other,
                        found_rows: None,
                        params: 0,
                        deferred: Vec::new(),
                        system: Vec::new(),
                    };
                    self.forward(forward, more, rows_mode, None).await
                }
            };
        }
        let (action, filter) = admin::classify(&tokens);
        let keeps_warnings = matches!(action, Action::Show(Show::Warnings | Show::CountWarnings))
            || tokens
                .iter()
                .any(|t| matches!(&t.tok, Tok::SysVar(v) if v == "warning_count"));
        if !keeps_warnings {
            self.warnings.clear();
        }
        match action {
            Action::Data if ["EXPLAIN", "DESCRIBE", "DESC"].iter().any(|w| crate::sqlcompat::kw(&tokens, 0, w)) => {
                Box::pin(self.explain(sql, tokens, more, rows_mode)).await
            }
            Action::Data => {
                if let Some(into) = super::routine::select_into(&tokens) {
                    return Ok(Box::pin(self.select_into_variables(sql, into, more)).await);
                }
                let tokens = if reports::sleeps(&tokens) {
                    match Box::pin(self.sleep(sql, tokens)).await {
                        Ok(t) => t,
                        Err(e) => {
                            self.err(&e);
                            return Ok(false);
                        }
                    }
                } else {
                    tokens
                };
                self.labels = reports::labels_of(&tokens);
                self.load_on_update(&tokens).await;
                self.load_names(&tokens).await;
                self.load_columns_view(&tokens).await;
                if let Err(e) = self.load_system_views(&tokens).await {
                    self.err(&e);
                    return Ok(false);
                }
                let translated = self.translated(sql, tokens, false);
                match translated {
                    Ok(mut forward) => {
                        self.leave_out_id(&mut forward).await;
                        // CREATE / DROP TEMPORARY TABLE do not commit what
                        // is open, in MySQL.
                        if temp.created.is_some() || !temp.dropped.is_empty() {
                            forward.kind = Kind::Write;
                        }
                        // Noted first: the connection may be cut off with
                        // the table made.
                        let noted = match (&temp.created, &self.bridge) {
                            (Some((_, table)), Some(b)) => self.made.will_make(b, table),
                            _ => false,
                        };
                        let ok = self.forward(forward, more, rows_mode, None).await?;
                        if ok {
                            if let Some((name, table)) = temp.created {
                                self.temp_tables.insert(name, table);
                            }
                            for name in temp.dropped {
                                if let (Some(table), Some(b)) = (self.temp_tables.remove(&name), &self.bridge) {
                                    self.made.forget(b, &table);
                                }
                            }
                        } else if noted
                            && let (Some((_, table)), Some(b)) = (&temp.created, &self.bridge)
                        {
                            self.made.forget(b, table);
                        }
                        Ok(ok)
                    }
                    Err(e) => {
                        self.err(&e);
                        Ok(false)
                    }
                }
            }
            Action::Ok => {
                if reports::sleeps(&tokens)
                    && let Err(e) = Box::pin(self.sleep(sql, tokens)).await
                {
                    self.err(&e);
                    return Ok(false);
                }
                self.ok_more(more);
                Ok(true)
            }
            Action::AlterDatabase { name, charsets } => {
                let name = name.unwrap_or_else(|| self.database_name().to_string());
                let known = if self.knows_database(&name) { Ok(()) } else { Err(super::databases::unknown(&name)) };
                match known.and_then(|_| charsets.iter().try_for_each(|c| check_charset(c))) {
                    Ok(()) => {
                        self.ok_more(more);
                        Ok(true)
                    }
                    Err(e) => {
                        self.err(&e);
                        Ok(false)
                    }
                }
            }
            Action::Error(e) => {
                self.err(&e);
                Ok(false)
            }
            Action::Use(db) => {
                Ok(self.use_database(&db, more).await)
            }
            Action::Begin {
                read_only,
                isolation,
            } => {
                if self.bridge().in_block() {
                    // START TRANSACTION commits an open one, in MySQL.
                    if let Err(e) = self.silent("COMMIT").await {
                        self.err(&results::error_from_engine(&e));
                        return Ok(false);
                    }
                }
                let sql = self.begin_sql(read_only, isolation);
                self.control(&sql, more).await
            }
            Action::Commit { chain } => {
                if !self.bridge().in_block() {
                    self.ok_more(more);
                    return Ok(true);
                }
                match self.silent("COMMIT").await {
                    Ok(tag) if tag == "ROLLBACK" => {
                        self.err(&MyError::new(
                            1180,
                            "HY000",
                            "Got error during COMMIT: the transaction was rolled back",
                        ));
                        Ok(false)
                    }
                    Ok(_) => {
                        if chain {
                            let sql = self.begin_sql(None, None);
                            return self.control(&sql, more).await;
                        }
                        self.ok_more(more);
                        Ok(true)
                    }
                    Err(e) => {
                        self.err(&results::error_from_engine(&e));
                        Ok(false)
                    }
                }
            }
            Action::Rollback { chain } => {
                if !self.bridge().in_block() {
                    self.ok_more(more);
                    return Ok(true);
                }
                if let Err(e) = self.silent("ROLLBACK").await {
                    self.err(&results::error_from_engine(&e));
                    return Ok(false);
                }
                if chain {
                    let sql = self.begin_sql(None, None);
                    return self.control(&sql, more).await;
                }
                self.ok_more(more);
                Ok(true)
            }
            Action::Savepoint(sql) => {
                // With autocommit off a transaction is always open in MySQL:
                // a SAVEPOINT right after COMMIT, a DDL statement or a SHOW
                // opens it, as any other statement would (Connector/J's
                // setSavepoint in Keycloak's migration was 25P01).
                if sql.trim_start().get(..9).is_some_and(|w| w.eq_ignore_ascii_case("SAVEPOINT"))
                    && !self.autocommit()
                    && !self.bridge().in_block()
                {
                    let begin = self.begin_sql(None, None);
                    if let Err(e) = self.silent(&begin).await {
                        self.err(&results::error_from_engine(&e));
                        return Ok(false);
                    }
                }
                self.control(&sql, more).await
            }
            Action::Set(assignments) => self.set(assignments, more).await,
            Action::SetTransaction {
                session,
                isolation,
                read_only,
            } => {
                if session {
                    let mut parts = Vec::new();
                    if let Some(level) = &isolation {
                        parts.push(format!("ISOLATION LEVEL {level}"));
                        let dashed = level.replace(' ', "-");
                        self.vars
                            .insert("transaction_isolation".into(), Value::Str(dashed.clone()));
                        self.vars.insert("tx_isolation".into(), Value::Str(dashed));
                    }
                    if let Some(ro) = read_only {
                        parts.push(if ro {
                            "READ ONLY".into()
                        } else {
                            "READ WRITE".into()
                        });
                        self.vars
                            .insert("transaction_read_only".into(), Value::Int(ro as i64));
                        self.vars
                            .insert("tx_read_only".into(), Value::Int(ro as i64));
                    }
                    if !parts.is_empty() {
                        let sql = format!(
                            "SET SESSION CHARACTERISTICS AS TRANSACTION {}",
                            parts.join(" ")
                        );
                        if let Err(e) = self.silent(&sql).await {
                            self.err(&results::error_from_engine(&e));
                            return Ok(false);
                        }
                    }
                } else {
                    if self.bridge().in_block() {
                        self.err(&MyError::new(1568, "25001", "Transaction characteristics can't be changed while a transaction is in progress"));
                        return Ok(false);
                    }
                    if isolation.is_some() {
                        self.next_isolation = isolation;
                    }
                    if read_only.is_some() {
                        self.next_read_only = read_only;
                    }
                }
                self.ok_more(more);
                Ok(true)
            }
            Action::Show(show) => Box::pin(self.show(show, filter, more, rows_mode)).await,
            Action::Kill { id, query_only } => match self.kill(id, query_only) {
                Ok(()) => {
                    self.ok_more(more);
                    Ok(true)
                }
                Err(e) => {
                    self.err(&e);
                    Ok(false)
                }
            },
        }
    }

    /// `SELECT … INTO @a, @b`; whether it succeeded. No row leaves the
    /// variables as they are, with a warning.
    async fn select_into_variables(
        &mut self,
        sql: &[u8],
        into: Result<super::routine::SelectInto, MyError>,
        more: bool,
    ) -> bool {
        let set: Result<bool, MyError> = async {
            let (mut query, names) = into?;
            if let Some(local) = names.iter().find(|n| !n.starts_with('@')) {
                return Err(MyError::new(1327, "42000", format!("Undeclared variable: {local}")));
            }
            if reports::sleeps(&query) {
                query = self.sleep(sql, query).await?;
            }
            let Some(row) = self.row_for(sql, query, names.len()).await? else { return Ok(false) };
            for (name, value) in names.iter().zip(row) {
                self.keep_user_var(name[1..].to_string(), value)?;
            }
            Ok(true)
        }
        .await;
        match set {
            Ok(found) => {
                if !found {
                    let none = no_data();
                    self.warnings.push(("Warning".into(), none.code, none.message));
                }
                self.row_count = if found { 1 } else { -1 };
                self.found_rows = u64::from(found);
                let status = self.status(more);
                let warnings = self.warnings.len() as u16;
                results::write_ok(&mut self.io, u64::from(found), 0, status, warnings, "", false);
                true
            }
            Err(e) => {
                self.err(&e);
                false
            }
        }
    }

    /// The one row a `SELECT … INTO` of `wanted` variables reads.
    async fn row_for(&mut self, text: &[u8], query: Vec<Token>, wanted: usize) -> Result<Option<Vec<Value>>, MyError> {
        let (columns, mut rows) = self.query_values(text, query).await?;
        if columns != wanted {
            return Err(MyError::new(1222, "21000", "The used SELECT statements have a different number of columns"));
        }
        if rows.len() > 1 {
            return Err(MyError::new(1172, "42000", "Result consisted of more than one row"));
        }
        Ok(rows.pop())
    }

    /// How many columns a client's query has, and its rows, read here.
    async fn query_values(&mut self, text: &[u8], tokens: Vec<Token>) -> Result<(usize, Vec<Vec<Value>>), MyError> {
        self.own_database(&tokens)?;
        self.load_names(&tokens).await;
        self.load_columns_view(&tokens).await;
        self.load_system_views(&tokens).await?;
        let forward = self.translated(text, tokens, false)?;
        let sql = forward.statements.last().cloned().unwrap_or_default();
        let (fields, rows) = self.fetch_in_block(&sql).await.map_err(|e| results::error_from_engine(&e))?;
        let value = |(k, cell): (usize, Option<String>)| value_of_cell(fields.get(k).map_or(25, |f| f.type_oid), cell);
        let rows = rows.into_iter().map(|r| r.into_iter().enumerate().map(value).collect()).collect();
        Ok((fields.len(), rows))
    }

    /// [`Self::fetch`] of a statement of the client's: in the transaction
    /// that AUTOCOMMIT = 0 opens for it, and in an open one so that its
    /// failure leaves what was done before (as [`Self::forward`]).
    async fn fetch_in_block(&mut self, sql: &str) -> Result<(Vec<PgField>, Vec<Vec<Option<String>>>), PgNotice> {
        if self.bridge().status == b'E' {
            let _ = self.silent("ROLLBACK").await;
        }
        if !self.autocommit() && !self.bridge().in_block() {
            let begin = self.begin_sql(None, None);
            self.silent(&begin).await?;
        }
        if !self.bridge().in_block() {
            return self.fetch(sql).await;
        }
        self.silent(&format!("SAVEPOINT {STATEMENT_SAVEPOINT}")).await?;
        let read = self.fetch(sql).await;
        if read.as_ref().is_err_and(|e| e.code == "40001" || e.code == "40P01") {
            let _ = self.silent("ROLLBACK").await;
            return read;
        }
        if read.is_err() {
            let _ = self.silent(&format!("ROLLBACK TO SAVEPOINT {STATEMENT_SAVEPOINT}")).await;
        }
        let _ = self.silent(&format!("RELEASE SAVEPOINT {STATEMENT_SAVEPOINT}")).await;
        read
    }

    fn ok_more(&mut self, more: bool) {
        let status = self.status(more);
        let warnings = self.warnings.len() as u16;
        results::write_ok(&mut self.io, 0, 0, status, warnings, "", false);
    }

    /// Transaction control, sent as is.
    async fn control(&mut self, sql: &str, more: bool) -> io::Result<bool> {
        match self.silent(sql).await {
            Ok(_) => {
                self.ok_more(more);
                Ok(true)
            }
            Err(e) => {
                self.err(&results::error_from_engine(&e));
                Ok(false)
            }
        }
    }

    // -----------------------------------------------------------------------
    // SET
    // -----------------------------------------------------------------------

    /// A SET's value: simple forms here, anything else by the engine.
    async fn evaluate(&mut self, tokens: &[Token]) -> Result<Option<Value>, MyError> {
        // `None` is DEFAULT.
        match tokens {
            [t] if t.is_word("DEFAULT") => return Ok(None),
            [t] if t.is_word("NULL") => return Ok(Some(Value::Null)),
            [t] if t.is_word("ON") || t.is_word("TRUE") => return Ok(Some(Value::Int(1))),
            [t] if t.is_word("OFF") || t.is_word("FALSE") => return Ok(Some(Value::Int(0))),
            [t] => match &t.tok {
                Tok::Num(n) => {
                    return Ok(Some(Value::number(n.clone())));
                }
                Tok::Str(s) => {
                    return Ok(Some(Value::Str(String::from_utf8_lossy(s).into_owned())));
                }
                Tok::Word(w) | Tok::Quoted(w) => return Ok(Some(Value::Str(w.clone()))),
                Tok::SysVar(name) => {
                    return self.system_variable(name).map(Some).ok_or_else(|| {
                        MyError::new(1193, "HY000", format!("Unknown system variable '{name}'"))
                    });
                }
                Tok::UserVar(name) => return Ok(Some(self.user_variable(name))),
                _ => {}
            },
            [m, t] if m.is_op("-") => {
                if let Tok::Num(n) = &t.tok {
                    if let Ok(v) = n.parse::<i64>() {
                        return Ok(Some(Value::Int(-v)));
                    }
                }
            }
            _ => {}
        }
        // `SELECT <expr>` through the translator and the engine.
        let mut select = vec![Token::word("SELECT")];
        select.extend(tokens.iter().cloned());
        select.push(Token::word("AS"));
        select.push(Token::raw("v"));
        self.own_database(&select)?;
        let forward = self.translated(b"", select, false)?;
        let sql = forward.statements.first().cloned().unwrap_or_default();
        match self.fetch(&sql).await {
            Ok((fields, rows)) => {
                let value = rows.first().and_then(|r| r.first().cloned()).flatten();
                let oid = fields.first().map(|f| f.type_oid).unwrap_or(25);
                Ok(Some(value_of_cell(oid, value)))
            }
            Err(e) => Err(results::error_from_engine(&e)),
        }
    }

    async fn set(&mut self, assignments: Vec<Assignment>, more: bool) -> io::Result<bool> {
        for a in assignments {
            if let Err(e) = self.assign(a).await {
                self.err(&e);
                return Ok(false);
            }
        }
        self.ok_more(more);
        Ok(true)
    }

    async fn assign(&mut self, a: Assignment) -> Result<(), MyError> {
        let tls = self.io.stream.is_secure();
        let port = self.shown_port();
        match a.target {
            Target::Names(cs) => {
                check_charset(&cs)?;
                for v in [
                    "character_set_client",
                    "character_set_connection",
                    "character_set_results",
                ] {
                    self.vars.insert(v.into(), Value::Str(cs.clone()));
                }
                Ok(())
            }
            Target::User(name) => {
                let value = self.evaluate(&a.value).await?.unwrap_or(Value::Null);
                self.keep_user_var(name, value)
            }
            Target::System(name) => {
                let limit = self.shared.config.limits.max_connections;
                let initial = admin::initial_variables(tls, port, limit);
                let value = match self.evaluate(&a.value).await? {
                    Some(v) => v,
                    None => initial.get(&name).cloned().unwrap_or(Value::Null),
                };
                let value = match value {
                    Value::Num(n) => Value::Str(n),
                    other => other,
                };
                let engine_error = |e: PgNotice| results::error_from_engine(&e);
                match name.as_str() {
                    "autocommit" => {
                        let on =
                            admin::as_switch(&value).ok_or_else(|| wrong_value(&name, &value))?;
                        if on == 1 && !self.autocommit() && self.bridge().in_block() {
                            self.silent("COMMIT").await.map_err(engine_error)?;
                        }
                        self.vars.insert(name, Value::Int(on));
                    }
                    "foreign_key_checks" => {
                        let on =
                            admin::as_switch(&value).ok_or_else(|| wrong_value(&name, &value))?;
                        self.vars.insert(name, Value::Int(on));
                        if on == 1 {
                            let pending = std::mem::take(&mut self.deferred_fks);
                            let own = self.database_name().to_string();
                            for (database, sql) in pending {
                                if database == own {
                                    self.silent(&sql).await.map_err(engine_error)?;
                                } else {
                                    self.other_database_fetch(&database, &sql).await?.map_err(engine_error)?;
                                }
                            }
                        }
                    }
                    "unique_checks"
                    | "sql_notes"
                    | "sql_warnings"
                    | "sql_safe_updates"
                    | "sql_auto_is_null"
                    | "sql_quote_show_create" => {
                        let on =
                            admin::as_switch(&value).ok_or_else(|| wrong_value(&name, &value))?;
                        self.vars.insert(name, Value::Int(on));
                    }
                    "character_set_client"
                    | "character_set_connection"
                    | "character_set_results"
                    | "collation_connection" => {
                        if let Value::Str(cs) = &value {
                            check_charset(cs.split('_').next().unwrap_or(cs))?;
                        }
                        self.vars.insert(name, value);
                    }
                    "net_write_timeout" => {
                        let seconds = value.text().and_then(|v| v.trim().parse::<i64>().ok());
                        let seconds = seconds.ok_or_else(|| wrong_value(&name, &value))?;
                        // MySQL's own range.
                        self.vars.insert(name, Value::Int(seconds.clamp(1, 31_536_000)));
                        self.limit_writes();
                    }
                    "time_zone" => {
                        let zone = value.text().unwrap_or_else(|| "SYSTEM".into());
                        let sql = time_zone_sql(&zone);
                        self.silent(&sql).await.map_err(|e| {
                            MyError::new(
                                1298,
                                "HY000",
                                format!("Unknown or incorrect time zone: '{zone}' ({})", e.message),
                            )
                        })?;
                        self.vars.insert(name, Value::Str(zone));
                    }
                    "transaction_isolation" | "tx_isolation" => {
                        let text = value.text().unwrap_or_default();
                        let words = admin::isolation_words(&text)
                            .ok_or_else(|| wrong_value(&name, &value))?;
                        self.silent(&format!(
                            "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL {words}"
                        ))
                        .await
                        .map_err(engine_error)?;
                        let dashed = words.replace(' ', "-");
                        self.vars
                            .insert("transaction_isolation".into(), Value::Str(dashed.clone()));
                        self.vars.insert("tx_isolation".into(), Value::Str(dashed));
                    }
                    "transaction_read_only" | "tx_read_only" => {
                        let on =
                            admin::as_switch(&value).ok_or_else(|| wrong_value(&name, &value))?;
                        let words = if on == 1 { "READ ONLY" } else { "READ WRITE" };
                        self.silent(&format!(
                            "SET SESSION CHARACTERISTICS AS TRANSACTION {words}"
                        ))
                        .await
                        .map_err(engine_error)?;
                        self.vars
                            .insert("transaction_read_only".into(), Value::Int(on));
                        self.vars.insert("tx_read_only".into(), Value::Int(on));
                    }
                    "max_execution_time" => {
                        let ms = value
                            .text()
                            .and_then(|t| t.parse::<u64>().ok())
                            .ok_or_else(|| wrong_value(&name, &value))?;
                        // The database's own limit bounds it where a
                        // statement starts, 0 (none) included.
                        self.silent(&format!("SET statement_timeout = {ms}"))
                            .await
                            .map_err(engine_error)?;
                        self.bridge().limit_statements(Some(ms));
                        self.vars.insert(name, Value::Int(ms as i64));
                    }
                    "cte_max_recursion_depth" => {
                        let depth = value.text().and_then(|t| t.trim().parse::<i64>().ok());
                        let depth = depth.ok_or_else(|| wrong_value(&name, &value))?;
                        // MySQL's own range.
                        let depth = depth.clamp(0, i64::from(u32::MAX));
                        self.bridge().limit_recursion(depth as u32).await.map_err(engine_error)?;
                        self.vars.insert(name, Value::Int(depth));
                    }
                    "innodb_lock_wait_timeout" => {
                        let s = value
                            .text()
                            .and_then(|t| t.parse::<u64>().ok())
                            .ok_or_else(|| wrong_value(&name, &value))?;
                        self.silent(&format!("SET lock_timeout = {}", s * 1000))
                            .await
                            .map_err(engine_error)?;
                        self.vars.insert(name, Value::Int(s as i64));
                    }
                    // A cap on a SELECT's rows, applied where the statement
                    // has no LIMIT of its own (`translate`). MySqlConnector
                    // sets it to 1 around every CommandBehavior.SingleRow
                    // read and back to DEFAULT after.
                    "sql_select_limit" => {
                        let text = value.text().unwrap_or_default();
                        let text = text.trim();
                        let limit = if text.is_empty() || text.eq_ignore_ascii_case("default") {
                            "18446744073709551615".to_string()
                        } else {
                            text.parse::<u64>().map_err(|_| wrong_value(&name, &value))?.to_string()
                        };
                        self.vars.insert(name, Value::Str(limit));
                    }
                    _ => {
                        // Stored, read back by SELECT @@name; no other effect.
                        self.vars.insert(name, value);
                    }
                }
                Ok(())
            }
        }
    }

    // -----------------------------------------------------------------------
    // SHOW
    // -----------------------------------------------------------------------

    /// Sends locally built rows, filtered by a SHOW's LIKE or WHERE.
    async fn send_rows(
        &mut self,
        columns: Vec<MyColumn>,
        mut rows: Vec<Vec<Option<String>>>,
        filter: Filter,
        more: bool,
        rows_mode: Rows,
    ) -> io::Result<bool> {
        if let Some(pattern) = &filter.like {
            rows.retain(|r| {
                r.first()
                    .cloned()
                    .flatten()
                    .is_some_and(|v| admin::like_matches(pattern, &v))
            });
        }
        if let Some(condition) = filter.condition {
            match self.filter_rows(&columns, rows, condition).await {
                Ok(kept) => rows = kept,
                Err(e) => {
                    self.err(&e);
                    return Ok(false);
                }
            }
        }
        let schema = self.database_name().to_string();
        let at = self.io.begin();
        put_lenenc_int(self.io.buf(), columns.len() as u64);
        self.io.end(at);
        for c in &columns {
            results::write_column(&mut self.io, &schema, c);
        }
        if !self.deprecate_eof() {
            let status = self.status(more);
            results::write_eof(&mut self.io, status, 0);
        }
        for row in &rows {
            let cells: Vec<Option<&[u8]>> = row
                .iter()
                .map(|c| c.as_deref().map(str::as_bytes))
                .collect();
            match rows_mode {
                Rows::Text => results::write_text_row(&mut self.io, &columns, &cells),
                Rows::Binary => {
                    let _ = results::write_binary_row(&mut self.io, &columns, &cells);
                }
            }
        }
        self.found_rows = rows.len() as u64;
        self.end_of_rows(more);
        Ok(true)
    }

    /// `SHOW … WHERE cond`: the rows run through the engine as a VALUES list.
    async fn filter_rows(
        &mut self,
        columns: &[MyColumn],
        rows: Vec<Vec<Option<String>>>,
        condition: Vec<Token>,
    ) -> Result<Vec<Vec<Option<String>>>, MyError> {
        if rows.is_empty() {
            return Ok(rows);
        }
        let names: Vec<String> = columns.iter().map(|c| c.name.clone()).collect();
        let mut where_tokens = Vec::new();
        for t in condition {
            let replaced = match t.ident() {
                Some(id) => names
                    .iter()
                    .position(|n| n.eq_ignore_ascii_case(id))
                    .map(|k| Token::raw(format!("c{k}"))),
                None => None,
            };
            where_tokens.push(replaced.unwrap_or(t));
        }
        let condition = {
            let me = &*self;
            me.reading(where_tokens.len() * 4, || {
                let mut cx = translate::Cx::new(me, false);
                let rewritten = translate::rewrite_expr(where_tokens, &mut cx)?;
                translate::render(&rewritten)
            })?
        };
        let values: Vec<String> = rows
            .iter()
            .enumerate()
            .map(|(i, r)| {
                let mut cells = vec![i.to_string()];
                // A number compares as one: `WHERE Non_unique = 0`.
                cells.extend(r.iter().zip(columns).map(|(c, column)| match (c, column.type_code == results::T_LONGLONG) {
                    (Some(v), true) if v.parse::<i64>().is_ok() => format!("({v})::bigint"),
                    (_, true) => "NULL::bigint".into(),
                    (Some(v), false) => translate::string_sql(v.as_bytes()),
                    (None, false) => "NULL::text".into(),
                }));
                format!("({})", cells.join(", "))
            })
            .collect();
        let column_list: Vec<String> = (0..names.len()).map(|k| format!("c{k}")).collect();
        let sql = format!(
            "SELECT k FROM (VALUES {}) AS s(k, {}) WHERE {condition}",
            values.join(", "),
            column_list.join(", ")
        );
        let (_, kept) = self
            .fetch(&sql)
            .await
            .map_err(|e| results::error_from_engine(&e))?;
        let keep: std::collections::HashSet<usize> = kept
            .iter()
            .filter_map(|r| r.first().cloned().flatten())
            .filter_map(|v| v.parse().ok())
            .collect();
        Ok(rows
            .into_iter()
            .enumerate()
            .filter(|(i, _)| keep.contains(i))
            .map(|(_, r)| r)
            .collect())
    }

    async fn show(
        &mut self,
        show: Show,
        filter: Filter,
        more: bool,
        rows_mode: Rows,
    ) -> io::Result<bool> {
        let t = MyColumn::text;
        let db = self.database_name().to_string();
        // `SHOW TABLE STATUS FROM other`, `SHOW COLUMNS FROM t FROM other`
        // answer this session's own tables whatever they name. Where other
        // databases are hidden, one that is not this session's is unknown,
        // whether or not it is there, rather than answered as if it were.
        if let Some(name) = &filter.database
            && crate::core::policy_hooks::installed()
            && !name.eq_ignore_ascii_case(&db)
            && !super::databases::is_system(name)
            && !self.knows_database(name)
        {
            let error = super::databases::unknown(name);
            self.err(&error);
            return Ok(false);
        }
        match show {
            Show::Databases => {
                let rows = self.databases_shown().into_iter().map(|n| vec![Some(n)]).collect();
                self.send_rows(vec![t("Database")], rows, filter, more, rows_mode)
                    .await
            }
            Show::Tables { full, database } => {
                let target = database.unwrap_or_else(|| db.clone());
                if let Some(names) = system_views::system_tables(&target) {
                    let kind = if target.eq_ignore_ascii_case("mysql") { "BASE TABLE" } else { "SYSTEM VIEW" };
                    let mut columns = vec![t(&format!("Tables_in_{target}"))];
                    if full {
                        columns.push(t("Table_type"));
                    }
                    let rows = names
                        .into_iter()
                        .map(|n| if full { vec![Some(n), Some(kind.to_string())] } else { vec![Some(n)] })
                        .collect();
                    return self.send_rows(columns, rows, filter, more, rows_mode).await;
                }
                let listing = if target == db {
                    self.fetch("SELECT table_name, table_type FROM information_schema.tables WHERE table_schema = 'public' AND table_name <> 'rdb_roles' AND substring(table_name, 1, 2) <> '__' ORDER BY table_name").await
                } else {
                    match self.other_database_fetch(&target, "SELECT table_name, table_type FROM information_schema.tables WHERE table_schema = 'public' AND table_name <> 'rdb_roles' AND substring(table_name, 1, 2) <> '__' ORDER BY table_name").await {
                        Ok(r) => r,
                        Err(e) => {
                            self.err(&e);
                            return Ok(false);
                        }
                    }
                };
                let rows = match listing {
                    Ok((_, rows)) => rows,
                    Err(e) => {
                        self.err(&results::error_from_engine(&e));
                        return Ok(false);
                    }
                };
                let mut columns = vec![t(&format!("Tables_in_{target}"))];
                if full {
                    columns.push(t("Table_type"));
                }
                let rows = rows
                    .into_iter()
                    .map(|r| {
                        let mut out = vec![r.first().cloned().flatten().map(|n| shown_spaces(&n).into_owned())];
                        if full {
                            out.push(r.get(1).cloned().flatten());
                        }
                        out
                    })
                    .collect();
                self.send_rows(columns, rows, filter, more, rows_mode).await
            }
            Show::Columns { full, table } => {
                let described = match self.describe_table(&table).await {
                    Ok(d) => d,
                    Err(e) => {
                        self.err(&e);
                        return Ok(false);
                    }
                };
                let mut columns = vec![t("Field"), t("Type")];
                if full {
                    columns.push(t("Collation"));
                }
                columns.extend([t("Null"), t("Key"), t("Default"), t("Extra")]);
                if full {
                    columns.extend([t("Privileges"), t("Comment")]);
                }
                let rows = described
                    .into_iter()
                    .map(|c| {
                        let mut row = vec![Some(c.name), Some(c.mysql_type.clone())];
                        if full {
                            row.push(c.text.then(|| c.collation.to_string()));
                        }
                        row.extend([
                            Some(if c.nullable { "YES" } else { "NO" }.to_string()),
                            Some(c.key),
                            c.default,
                            Some(c.extra),
                        ]);
                        if full {
                            row.extend([
                                Some("select,insert,update,references".to_string()),
                                Some(c.comment),
                            ]);
                        }
                        row
                    })
                    .collect();
                self.send_rows(columns, rows, filter, more, rows_mode).await
            }
            Show::Index { table } => {
                let rows = match self.index_rows(&table) {
                    Ok(r) => r,
                    Err(e) => {
                        self.err(&e);
                        return Ok(false);
                    }
                };
                let columns = vec![
                    t("Table"),
                    MyColumn::int("Non_unique"),
                    t("Key_name"),
                    MyColumn::int("Seq_in_index"),
                    t("Column_name"),
                    t("Collation"),
                    MyColumn::int("Cardinality"),
                    MyColumn::int("Sub_part"),
                    t("Packed"),
                    t("Null"),
                    t("Index_type"),
                    t("Comment"),
                    t("Index_comment"),
                    t("Visible"),
                    t("Expression"),
                ];
                self.send_rows(columns, rows, filter, more, rows_mode).await
            }
            Show::CreateTable { table, view } => {
                let shown = shown_spaces(&translate::stored_name(&table)).into_owned();
                let text = match self.view_named(&table).await {
                    Ok(Some(found)) => {
                        return match self.create_view_text(&found).await {
                            Ok(text) => {
                                self.send_rows(
                                    vec![t("View"), t("Create View"), t("character_set_client"), t("collation_connection")],
                                    vec![vec![Some(shown), Some(text), Some("utf8mb4".into()), Some("utf8mb4_bin".into())]],
                                    Filter::default(),
                                    more,
                                    rows_mode,
                                )
                                .await
                            }
                            Err(e) => {
                                self.err(&e);
                                Ok(false)
                            }
                        };
                    }
                    Ok(None) => self.create_table_text(&table).await.and_then(|text| {
                        if view {
                            Err(MyError::new(1347, "HY000", format!("'{db}.{shown}' is not VIEW")))
                        } else {
                            Ok(text)
                        }
                    }),
                    Err(e) => Err(e),
                };
                let text = match text {
                    Ok(text) => text,
                    Err(e) => {
                        self.err(&e);
                        return Ok(false);
                    }
                };
                self.send_rows(
                    vec![t("Table"), t("Create Table")],
                    vec![vec![Some(shown), Some(text)]],
                    Filter::default(),
                    more,
                    rows_mode,
                )
                .await
            }
            Show::CreateDatabase { name } => {
                if !self.knows_database(&name) {
                    self.err(&super::databases::unknown(&name));
                    return Ok(false);
                }
                let text = format!(
                    "CREATE DATABASE `{name}` /*!40100 DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin */"
                );
                self.send_rows(
                    vec![t("Database"), t("Create Database")],
                    vec![vec![Some(name), Some(text)]],
                    Filter::default(),
                    more,
                    rows_mode,
                )
                .await
            }
            Show::Variables => {
                let mut all: BTreeMap<String, Option<String>> = self
                    .vars
                    .iter()
                    .map(|(k, v)| (k.clone(), v.text()))
                    .collect();
                all.insert(
                    "warning_count".into(),
                    Some(self.warnings.len().to_string()),
                );
                let rows = all.into_iter().map(|(k, v)| vec![Some(k), v]).collect();
                self.send_rows(
                    vec![t("Variable_name"), t("Value")],
                    rows,
                    filter,
                    more,
                    rows_mode,
                )
                .await
            }
            Show::Status => {
                let uptime = self.shared.started.elapsed().as_secs().to_string();
                let (threads, running, questions) = self.activity();
                let rows = vec![
                    vec![Some("Uptime".into()), Some(uptime.clone())],
                    vec![Some("Uptime_since_flush_status".into()), Some(uptime)],
                    vec![Some("Queries".into()), Some(questions.to_string())],
                    vec![Some("Threads_cached".into()), Some("0".into())],
                    vec![Some("Threads_running".into()), Some(running.to_string())],
                    vec![
                        Some("Threads_connected".into()),
                        Some(threads.to_string()),
                    ],
                    vec![
                        Some("Questions".into()),
                        Some(questions.to_string()),
                    ],
                    vec![
                        Some("Ssl_cipher".into()),
                        Some(
                            if matches!(self.io.stream, MyStream::Tls(_))
                                || self.io.stream.is_tls_unix()
                            {
                                "TLS".into()
                            } else {
                                String::new()
                            },
                        ),
                    ],
                ];
                self.send_rows(
                    vec![t("Variable_name"), t("Value")],
                    rows,
                    filter,
                    more,
                    rows_mode,
                )
                .await
            }
            Show::Warnings => {
                let rows = self
                    .warnings
                    .iter()
                    .map(|(level, code, message)| {
                        vec![
                            Some(level.clone()),
                            Some(code.to_string()),
                            Some(message.clone()),
                        ]
                    })
                    .collect();
                self.send_rows(
                    vec![t("Level"), MyColumn::int("Code"), t("Message")],
                    rows,
                    filter,
                    more,
                    rows_mode,
                )
                .await
            }
            Show::CountWarnings => {
                let n = self.warnings.len().to_string();
                self.send_rows(
                    vec![MyColumn::int("@@session.warning_count")],
                    vec![vec![Some(n)]],
                    Filter::default(),
                    more,
                    rows_mode,
                )
                .await
            }
            Show::Engines => {
                let rows = system_views::engine_rows();
                self.send_rows(
                    vec![
                        t("Engine"),
                        t("Support"),
                        t("Comment"),
                        t("Transactions"),
                        t("XA"),
                        t("Savepoints"),
                    ],
                    rows,
                    filter,
                    more,
                    rows_mode,
                )
                .await
            }
            Show::Charset => {
                let rows = vec![
                    vec![
                        Some("binary".into()),
                        Some("Binary pseudo charset".into()),
                        Some("binary".into()),
                        Some("1".into()),
                    ],
                    vec![
                        Some("utf8mb4".into()),
                        Some("UTF-8 Unicode".into()),
                        Some("utf8mb4_bin".into()),
                        Some("4".into()),
                    ],
                ];
                self.send_rows(
                    vec![
                        t("Charset"),
                        t("Description"),
                        t("Default collation"),
                        MyColumn::int("Maxlen"),
                    ],
                    rows,
                    filter,
                    more,
                    rows_mode,
                )
                .await
            }
            Show::Collation => {
                let rows = system_views::collation_rows();
                self.send_rows(
                    vec![
                        t("Collation"),
                        t("Charset"),
                        MyColumn::int("Id"),
                        t("Default"),
                        t("Compiled"),
                        MyColumn::int("Sortlen"),
                        t("Pad_attribute"),
                    ],
                    rows,
                    filter,
                    more,
                    rows_mode,
                )
                .await
            }
            Show::Processlist => {
                let rows = self.connections_shown();
                self.send_rows(
                    vec![
                        MyColumn::int("Id"),
                        t("User"),
                        t("Host"),
                        t("db"),
                        t("Command"),
                        MyColumn::int("Time"),
                        t("State"),
                        t("Info"),
                    ],
                    rows,
                    filter,
                    more,
                    rows_mode,
                )
                .await
            }
            Show::Grants { user } => match self.grants(user).await {
                Ok((user, rows)) => self.send_rows(vec![t(&format!("Grants for {user}@%"))], rows, filter, more, rows_mode).await,
                Err(e) => {
                    self.err(&e);
                    Ok(false)
                }
            },
            Show::Maintain { op, tables } => self.maintain(op, tables, more, rows_mode).await,
            Show::TableStatus => {
                let listed = match self.listed(true).await {
                    Ok(listed) => listed,
                    Err(e) => {
                        self.err(&results::error_from_engine(&e));
                        return Ok(false);
                    }
                };
                let rows = listed
                    .into_iter()
                    .map(|s| {
                        let table = |v: &str| (!s.view).then(|| v.to_string());
                        vec![
                            Some(s.shown.clone()),
                            table("InnoDB"),
                            table("10"),
                            table("Dynamic"),
                            table(&s.rows.to_string()),
                            table(&s.bytes.checked_div(s.rows).unwrap_or(0).to_string()),
                            table(&s.bytes.to_string()),
                            table("0"),
                            table("0"),
                            table("0"),
                            s.next.map(|n| n.to_string()),
                            None,
                            None,
                            None,
                            table("utf8mb4_bin"),
                            None,
                            Some(String::new()),
                            Some(if s.view { "VIEW".into() } else { s.comment.clone() }),
                        ]
                    })
                    .collect();
                let i = MyColumn::int;
                self.send_rows(
                    vec![
                        t("Name"),
                        t("Engine"),
                        i("Version"),
                        t("Row_format"),
                        i("Rows"),
                        i("Avg_row_length"),
                        i("Data_length"),
                        i("Max_data_length"),
                        i("Index_length"),
                        i("Data_free"),
                        i("Auto_increment"),
                        t("Create_time"),
                        t("Update_time"),
                        t("Check_time"),
                        t("Collation"),
                        i("Checksum"),
                        t("Create_options"),
                        t("Comment"),
                    ],
                    rows,
                    filter,
                    more,
                    rows_mode,
                )
                .await
            }
            Show::Empty(names) => {
                let columns = names.into_iter().map(t).collect();
                self.send_rows(columns, Vec::new(), Filter::default(), more, rows_mode)
                    .await
            }
        }
    }

    /// A session of another database, with this one's login.
    async fn open_other(
        &mut self,
        database: &str,
        watch: Option<StdArc<crate::pgwire::PeerWatch>>,
    ) -> Result<PgBridge, MyError> {
        if !self.knows_database(database) {
            return Err(super::databases::unknown(database));
        }
        let options = BridgeOptions {
            login: self.login.clone(),
            limits: self.shared.config.limits,
            watch,
            parameters: HashMap::from([("database".to_string(), database.to_string())]),
            lenient_booleans: true,
            implicit_assignment: true,
            room_given: false,
            port: Some("mysql"),
            end: Some(self.registered.end.clone()),
        };
        match PgBridge::open(self.shared.catalog.clone(), database, options).await {
            Ok(mut b) => {
                b.limit_recursion(self.recursion_depth()).await.map_err(|n| results::error_from_engine(&n))?;
                Ok(b)
            }
            Err(OpenRefused::NoDatabase) => Err(super::databases::unknown(database)),
            // Not admitted there: another database's roles are another
            // set of accounts (`proxied::login_for`).
            Err(OpenRefused::Denied(why)) => Err(MyError::new(
                1044,
                "42000",
                format!("Access denied for user '{}' to database '{database}': {why}", self.user),
            )),
            // Its database's or its role's connection limit.
            Err(OpenRefused::Io(e)) if e.kind() == io::ErrorKind::ResourceBusy => {
                Err(MyError::new(1040, "08004", format!("Too many connections: {e}")))
            }
            Err(_) => Err(MyError::new(1105, "HY000", format!("database '{database}' cannot be read now"))),
        }
    }

    async fn other_database_fetch(
        &mut self,
        database: &str,
        sql: &str,
    ) -> Result<Result<(Vec<PgField>, Vec<Vec<Option<String>>>), PgNotice>, MyError> {
        let mut bridge = self.open_other(database, None).await?;
        let own = self.bridge.as_mut().unwrap();
        bridge.go_on_from(own);
        std::mem::swap(own, &mut bridge);
        let result = self.fetch(sql).await;
        let own = self.bridge.as_mut().unwrap();
        std::mem::swap(own, &mut bridge);
        go_back_from(own, &mut bridge);
        bridge.terminate().await;
        Ok(result)
    }

    /// MySQL's `information_schema.columns`, as a derived table, when the
    /// statement reads it: SHOW COLUMNS' answers (`described_from`) for
    /// every table, in MySQL's columns. The engine's view has PostgreSQL's
    /// (`integer`, `nextval(…)` defaults) and none of COLUMN_TYPE,
    /// COLUMN_KEY, EXTRA; Doctrine's MySQL schema reader (Nextcloud's
    /// install) and Liquibase read them.
    async fn load_columns_view(&mut self, tokens: &[Token]) {
        self.columns_view = None;
        let wanted = match columns_scope(tokens) {
            None => return,
            Some(ColumnsScope::All) => None,
            Some(ColumnsScope::Tables(t)) => Some(t),
            // Translated again at each execute with the value in place.
            Some(ColumnsScope::Unbound) => Some(Vec::new()),
        };
        Box::pin(self.build_columns_view(wanted)).await
    }

    /// [`Self::load_columns_view`] for the tables of `wanted`, or all: rare,
    /// so its state is not part of every statement's.
    async fn build_columns_view(&mut self, wanted: Option<Vec<String>>) {
        let guard = self.bridge().in_block();
        if guard {
            let _ = self.silent("SAVEPOINT rdb_mysql_columns").await;
        }
        let only = wanted.as_ref().map_or_else(String::new, |w| {
            // The engine's view shows a name's spaces as spaces.
            let mut names: Vec<String> = Vec::new();
            for n in w {
                names.push(translate::string_sql(n.as_bytes()));
                let stored = translate::stored_name(n);
                if stored != *n {
                    names.push(translate::string_sql(stored.as_bytes()));
                }
            }
            if names.is_empty() {
                " WHERE 1 = 0".to_string()
            } else {
                format!(" WHERE lower(table_name) IN ({})", names.join(", "))
            }
        });
        let read = self
            .fetch_system(&format!(
                "SELECT table_name, {ENGINE_COLUMNS} FROM information_schema.columns{only} ORDER BY table_name, ordinal_position"
            ))
            .await;
        if guard {
            if read.is_err() {
                let _ = self.silent("ROLLBACK TO SAVEPOINT rdb_mysql_columns").await;
            }
            let _ = self.silent("RELEASE SAVEPOINT rdb_mysql_columns").await;
        }
        let Ok((_, rows)) = read else { return };
        let database = self.database().clone();
        let notes = self.load_notes().await;
        let mut names: Vec<String> = rows.iter().filter_map(|r| r.first()?.as_deref().map(translate::stored_name)).collect();
        names.dedup();
        // What cannot be asked is not shown.
        let held = self.visible(&names).await.unwrap_or_else(|_| Some(Default::default()));
        // Each relation's columns: the tables', then the views'.
        let mut relations: Vec<(String, Vec<Described>)> = Vec::new();
        let mut at = 0;
        while at < rows.len() {
            let table = rows[at].first().cloned().flatten().unwrap_or_default();
            let mut end = at;
            while end < rows.len() && rows[end].first().cloned().flatten().unwrap_or_default() == table {
                end += 1;
            }
            let group: Vec<Vec<Option<String>>> = rows[at..end].iter().map(|r| r[1..].to_vec()).collect();
            at = end;
            if table.starts_with("__") || table == crate::auth::ROLE_TABLE {
                continue;
            }
            let name = translate::stored_name(&table);
            if held.as_ref().is_some_and(|held| !held.contains(&name)) {
                continue;
            }
            let Some(view) = database.schema_view(&name) else { continue };
            relations.push((shown_spaces(&name).into_owned(), described_from(view.schema(), group, &name, &notes)));
        }
        // A view names no types where the engine keeps it: its query is
        // described. MySQL answers a view's columns as a table's.
        for view in crate::core::rql::views::load(&database, None, None).await.unwrap_or_default() {
            let shown = shown_spaces(&view.name).into_owned();
            if view.name.starts_with("__")
                || relations.iter().any(|(n, _)| *n == shown)
                || wanted.as_ref().is_some_and(|w| !w.iter().any(|n| *n == shown || *n == view.name))
                || !self.may_read(&view.name).await
            {
                continue;
            }
            let sql = format!("SELECT * FROM {}", crate::sqlcompat::ident_sql(&view.name));
            if let Ok(described) = self.query_columns(&sql).await {
                relations.push((shown, described));
            }
        }
        let db = self.database_name().to_string();
        let lit = |v: Option<&str>| v.map_or_else(|| "NULL".to_string(), |v| translate::string_sql(v.as_bytes()));
        let num = |v: Option<i64>, first: bool| match v {
            None => "CAST(NULL AS BIGINT)".to_string(),
            Some(v) if first || i32::try_from(v).is_err() => format!("CAST({v} AS BIGINT)"),
            Some(v) => v.to_string(),
        };
        let mut out: Vec<String> = Vec::new();
        for (table, described) in relations {
            let declared = self.names.get(&table);
            let shown_table = declared.and_then(|d| d.get("")).cloned().unwrap_or_else(|| table.clone());
            for (k, d) in described.into_iter().enumerate() {
                let facts = shown::facts(&d.mysql_type);
                // The first row's cells carry the columns' types.
                let first = out.is_empty();
                let shown = declared.and_then(|m| m.get(&d.name)).cloned().unwrap_or_else(|| d.name.clone());
                out.push(format!(
                    "({db}, {db}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, 'select,insert,update,references', {}, '')",
                    lit(Some(&shown_table)),
                    lit(Some(&shown)),
                    k + 1,
                    lit(d.default.as_deref()),
                    lit(Some(if d.nullable { "YES" } else { "NO" })),
                    lit(Some(shown::base_type(&d.mysql_type))),
                    num(facts.length, first),
                    num(facts.octets, first),
                    num(facts.precision, first),
                    num(facts.scale, first),
                    num(facts.fraction, first),
                    lit(d.text.then_some("utf8mb4")),
                    lit(d.text.then_some(d.collation)),
                    lit(Some(&d.mysql_type)),
                    lit(Some(&d.key)),
                    lit(Some(&d.extra)),
                    lit(Some(&d.comment)),
                    db = lit(Some(&db)),
                ));
            }
        }
        let cols = "table_catalog, table_schema, table_name, column_name, ordinal_position, column_default, is_nullable, \
                    data_type, character_maximum_length, character_octet_length, numeric_precision, numeric_scale, \
                    datetime_precision, character_set_name, collation_name, column_type, column_key, extra, privileges, \
                    column_comment, generation_expression";
        self.columns_view = Some(if out.is_empty() {
            format!(
                "(SELECT * FROM (VALUES (CAST(NULL AS TEXT), CAST(NULL AS TEXT), CAST(NULL AS TEXT), CAST(NULL AS TEXT), \
                 CAST(NULL AS BIGINT), CAST(NULL AS TEXT), CAST(NULL AS TEXT), CAST(NULL AS TEXT), CAST(NULL AS BIGINT), \
                 CAST(NULL AS BIGINT), CAST(NULL AS BIGINT), CAST(NULL AS BIGINT), CAST(NULL AS BIGINT), CAST(NULL AS TEXT), \
                 CAST(NULL AS TEXT), CAST(NULL AS TEXT), CAST(NULL AS TEXT), CAST(NULL AS TEXT), CAST(NULL AS TEXT), \
                 CAST(NULL AS TEXT), CAST(NULL AS TEXT))) AS v({cols}) WHERE 1 = 0)"
            )
        } else {
            format!("(SELECT * FROM (VALUES {}) AS v({cols}))", out.join(", "))
        });
    }
}

/// The tables a read of `information_schema.columns` can need rows of.
#[derive(Debug, PartialEq)]
enum ColumnsScope {
    /// Any table: every table's rows are built.
    All,
    /// Only these (lowercased): the WHERE pins `table_name` to them.
    Tables(Vec<String>),
    /// `table_name = ?`: known only at execute.
    Unbound,
}

/// What a statement reads of `information_schema.columns`; `None` when it
/// does not name it. Building the view costs a derived-table row per column
/// of the database (~1.3 s a statement in Gitea's 120 tables, which asks one
/// table at a time, 234 times at start), so a lone read whose WHERE pins
/// `table_name` gets that table's rows only. The narrowing only has to keep
/// a superset: the WHERE still runs on what is built. Anything it cannot
/// read for sure (a join, a subquery, a UNION, an OR or NOT) builds all.
fn columns_scope(tokens: &[Token]) -> Option<ColumnsScope> {
    let named = |w: &str| tokens.iter().any(|t| t.ident().is_some_and(|i| i.eq_ignore_ascii_case(w)));
    if !named("information_schema") || !named("columns") {
        return None;
    }
    let all = Some(ColumnsScope::All);
    let selects = tokens.iter().filter(|t| t.is_word("SELECT")).count();
    if selects != 1 || tokens.iter().any(|t| t.is_word("UNION") || t.is_word("JOIN")) {
        return all;
    }
    // The top-level FROM ... WHERE: one relation, no subquery.
    let mut depth = 0i32;
    let (mut from, mut where_at) = (None, None);
    for (k, t) in tokens.iter().enumerate() {
        if t.is_op("(") {
            depth += 1;
        } else if t.is_op(")") {
            depth -= 1;
        } else if depth == 0 && t.is_word("FROM") && from.is_none() {
            from = Some(k);
        } else if depth == 0 && t.is_word("WHERE") && where_at.is_none() {
            where_at = Some(k);
        }
    }
    let (Some(from), Some(where_at)) = (from, where_at) else { return all };
    if from > where_at || tokens[from + 1..where_at].iter().any(|t| t.is_op(",") || t.is_op("(")) {
        return all;
    }
    let end = tokens[where_at..]
        .iter()
        .position(|t| ["ORDER", "GROUP", "HAVING", "LIMIT", "FOR", "LOCK", "INTO"].iter().any(|w| t.is_word(w)))
        .map_or(tokens.len(), |p| where_at + p);
    let clause = &tokens[where_at + 1..end];
    if clause.iter().any(|t| {
        ["OR", "XOR", "NOT", "BETWEEN", "CASE"].iter().any(|w| t.is_word(w)) || t.is_op("||") || t.is_op("!")
    }) {
        return all;
    }
    // A pin is a whole conjunct: `[q.]table_name = v` or `v = [q.]table_name`
    // with an AND (or the clause's edge) on both sides, so neither
    // `table_name = 'a' = 0` nor `IF(table_name = 'a', …)` counts.
    let edge = |k: Option<usize>| k.is_none_or(|k| clause[k].is_word("AND") || clause[k].is_op("&&"));
    let after = |k: usize| k >= clause.len() || clause[k].is_word("AND") || clause[k].is_op("&&");
    // The start of the column reference ending at `k` (`q . table_name`).
    let start = |k: usize| {
        if k >= 2 && clause[k - 1].is_op(".") && clause[k - 2].ident().is_some() { k - 2 } else { k }
    };
    let mut tables = Vec::new();
    let mut unbound = false;
    for k in 0..clause.len() {
        if !clause[k].ident().is_some_and(|i| i.eq_ignore_ascii_case("table_name")) {
            continue;
        }
        let s = start(k);
        let value = if edge(s.checked_sub(1)) && clause.get(k + 1).is_some_and(|t| t.is_op("=")) && after(k + 3) {
            clause.get(k + 2)
        } else if s >= 2 && clause[s - 1].is_op("=") && edge(s.checked_sub(3)) && after(k + 1) {
            Some(&clause[s - 2])
        } else {
            None
        };
        match value.map(|t| &t.tok) {
            Some(Tok::Str(s)) => tables.push(String::from_utf8_lossy(s).to_lowercase()),
            Some(Tok::Param(_)) => unbound = true,
            _ => {}
        }
    }
    // Two pins are both true of a row; either one narrows enough.
    if let Some(first) = tables.first() {
        return Some(ColumnsScope::Tables(vec![first.clone()]));
    }
    if unbound {
        return Some(ColumnsScope::Unbound);
    }
    all
}

/// SHOW COLUMNS' description of a table's columns from the engine's
/// `information_schema.columns` rows ([`ENGINE_COLUMNS`]), completed with
/// what this front end recorded of `table` ([`shown::settle`]).
fn described_from(
    schema: &crate::core::row::schema::TableSchema,
    rows: Vec<Vec<Option<String>>>,
    table: &str,
    notes: &shown::Notes,
) -> Vec<Described> {
    {
        let primary: Vec<String> = schema.primary_key.iter().cloned().collect();
        let unique: Vec<String> = schema
            .unique_keys
            .iter()
            .filter(|k| !k.is_deleted && k.exclusion.is_none() && k.columns.len() == 1)
            // A key on a collation's companion is a key on its column.
            .map(|k| {
                crate::core::rql::collation::companion_of(&k.columns[0])
                    .map_or_else(|| k.columns[0].clone(), |(base, _)| base.to_string())
            })
            .chain(
                schema
                    .fields
                    .iter()
                    .filter(|f| f.is_unique && !f.is_deleted)
                    .map(|f| f.name.clone()),
            )
            .collect();
        let indexed: Vec<String> = schema
            .secondary_indexes
            .iter()
            .filter(|i| !i.is_deleted)
            .filter_map(|i| i.columns.first())
            .filter_map(|w| {
                schema
                    .fields
                    .iter()
                    .find(|f| f.write_order as u32 == *w && !f.is_deleted)
            })
            .map(|f| crate::core::rql::collation::companion_of(&f.name).map_or_else(|| f.name.clone(), |(b, _)| b.to_string()))
            .chain(
                schema
                    .unique_keys
                    .iter()
                    .filter(|k| !k.is_deleted && k.exclusion.is_none() && k.columns.len() > 1)
                    .map(|k| k.columns[0].clone()),
            )
            .collect();
        let mut out = Vec::new();
        for r in rows {
            let get = |k: usize| r.get(k).cloned().flatten();
            // The view shows a name as it was written; the schema keeps
            // it in the catalogue's form.
            let column = get(0).unwrap_or_default();
            let column = schema
                .fields
                .iter()
                .find(|f| !f.is_deleted && shown_spaces(&f.name) == shown_spaces(&column))
                .map_or(column, |f| f.name.to_string());
            let data_type = get(1).unwrap_or_default();
            let (mysql_type, text) = mysql_type_name(&data_type, get(2), get(3), get(4), get(6));
            let default_expr = schema
                .defaults
                .iter()
                .filter(|d| !d.is_deleted && d.column == column)
                .map(|d| d.shown().into_owned())
                .next_back();
            let auto = default_expr
                .as_deref()
                .is_some_and(|d| d.trim_start().to_ascii_lowercase().starts_with("nextval("));
            let key = if primary.contains(&column) {
                "PRI"
            } else if unique.contains(&column) {
                "UNI"
            } else if indexed.contains(&column) {
                "MUL"
            } else {
                ""
            };
            let collation = match crate::core::rql::collation::of(&column, &schema.fields) {
                crate::core::rql::collation::Strength::Binary | crate::core::rql::collation::Strength::GuidOrder => "utf8mb4_bin",
                crate::core::rql::collation::Strength::CaseInsensitive => "utf8mb4_0900_as_ci",
                crate::core::rql::collation::Strength::CaseAccentInsensitive => "utf8mb4_0900_ai_ci",
            };
            let mut described = Described {
                nullable: get(5).as_deref() == Some("YES") && !primary.contains(&column),
                name: shown_spaces(&column).into_owned(),
                mysql_type,
                text,
                collation,
                key: key.to_string(),
                expression: default_expr,
                default: None,
                default_sql: None,
                extra: if auto { "auto_increment".into() } else { String::new() },
                on_update: None,
                comment: String::new(),
                auto,
            };
            shown::settle(&mut described, table, notes);
            out.push(described);
        }
        out
    }
}

impl Session {

    fn index_rows(&mut self, table: &str) -> Result<Vec<Vec<Option<String>>>, MyError> {
        // A system view has no keys.
        if table.split_once('.').is_some_and(|(schema, _)| super::databases::is_system(schema)) {
            return Ok(Vec::new());
        }
        index_rows_of(self.database(), table).ok_or_else(|| {
            MyError::new(1146, "42S02", format!("Table '{}.{}' doesn't exist", self.database_name(), table))
        })
    }
}

/// `SHOW INDEX`'s rows for `table`, one per key column, in its columns'
/// order (Table, Non_unique, Key_name, Seq_in_index, Column_name, …); `None`
/// when there is no such table. Shared with `information_schema.STATISTICS`
/// (`translate`). A primary key is `PRIMARY` however it was declared, as
/// MySQL names it: a composite one was `<table>_pkey`, a UNIQUE KEY to
/// Connector/J, so Liquibase added it a second time (42P16).
pub(crate) fn index_rows_of(database: &Database, table: &str) -> Option<Vec<Vec<Option<String>>>> {
    {
        let name = translate::stored_name(table);
        let shown = |name: &str| Some(shown_spaces(name).into_owned());
        let view = database.schema_view(&name)?;
        let schema = view.schema();
        let mut rows = Vec::new();
        let mut push = |key: &str, non_unique: bool, columns: &[String], kind: &str| {
            for (seq, column) in columns.iter().enumerate() {
                rows.push(vec![
                    shown(&name),
                    Some((non_unique as u8).to_string()),
                    shown(key),
                    Some((seq + 1).to_string()),
                    shown(column),
                    Some("A".into()),
                    None,
                    None,
                    None,
                    Some(String::new()),
                    Some(kind.into()),
                    Some(String::new()),
                    Some(String::new()),
                    Some("YES".into()),
                    None,
                ]);
            }
        };
        if let Some(pk) = &schema.primary_key {
            push("PRIMARY", false, std::slice::from_ref(pk), "BTREE");
        }
        for key in schema.unique_keys.iter().filter(|k| !k.is_deleted && k.exclusion.is_none()) {
            // The primary key's own constraint is the PRIMARY row already.
            if schema
                .primary_key
                .as_ref()
                .is_some_and(|pk| key.columns.len() == 1 && &key.columns[0] == pk)
            {
                continue;
            }
            let columns: Vec<String> = key
                .columns
                .iter()
                .map(|c| crate::core::rql::collation::companion_of(c).map_or_else(|| c.clone(), |(b, _)| b.to_string()))
                .collect();
            let primary = key.primary && schema.primary_key.is_none();
            push(
                if primary { "PRIMARY" } else { translate::plain_index_name(&name, &key.name) },
                false,
                &columns,
                "BTREE",
            );
        }
        for index in schema.secondary_indexes.iter().filter(|i| !i.is_deleted) {
            let columns: Vec<String> = index
                .columns
                .iter()
                .filter_map(|w| {
                    schema
                        .fields
                        .iter()
                        .find(|f| f.write_order as u32 == *w && !f.is_deleted)
                })
                .map(|f| {
                    crate::core::rql::collation::companion_of(&f.name)
                        .map_or_else(|| f.name.clone(), |(b, _)| b.to_string())
                })
                .collect();
            // A full-text key, as MySQL lists one (and SHOW CREATE TABLE
            // writes it back, which a dump reloads).
            let kind = if index.method.is_text() { "FULLTEXT" } else { "BTREE" };
            push(
                translate::plain_index_name(&name, &index.name),
                !index.unique,
                &columns,
                kind,
            );
        }
        Some(rows)
    }
}

impl Session {
    // -----------------------------------------------------------------------
    // Prepared statements
    // -----------------------------------------------------------------------

    async fn com_prepare(&mut self, sql: &[u8]) -> io::Result<()> {
        let room = match room_to_read(self.bridge.as_ref().map_or("", |b| b.database.name.as_str()), sql, self.mode()).await {
            Ok(room) => room,
            Err(e) => {
                self.err(&e);
                return Ok(());
            }
        };
        let tokens = match self.tokens_of(sql) {
            Ok(t) => t,
            Err(e) => {
                self.err(&e);
                return Ok(());
            }
        };
        drop(room);
        let mut statements = lex::split_statements(tokens);
        if statements.len() != 1 {
            self.err(&MyError::syntax(if statements.is_empty() {
                "Query was empty"
            } else {
                "a prepared statement holds one statement"
            }));
            return Ok(());
        }
        let tokens = self.rename_temp_references(statements.pop().unwrap());
        let params = tokens
            .iter()
            .filter(|t| matches!(t.tok, Tok::Param(_)))
            .count();
        let database = self.database_name().to_string();
        // Shared with the other sessions that prepared the same.
        let shared = std::str::from_utf8(sql).ok().map(|text| self.kept.text(&database, text));
        let bytes = crate::core::kept::statement_bytes(sql.len(), params);
        let kept = match self.kept.keep_statement(&database, bytes, true, shared.as_ref()) {
            Ok(kept) => kept,
            Err(full) => {
                self.err(&MyError::new(1461, "42000", full.message()));
                return Ok(());
            }
        };
        let id = self.next_statement;
        self.next_statement = self.next_statement.wrapping_add(1).max(1);
        let (action, _) = admin::classify(&tokens);
        let mut prepared = Prepared {
            engine_name: None,
            kind: Kind::Other,
            sql: shared.map_or_else(|| StdArc::from(sql), StdArc::from),
            params,
            keyless: false,
            id_params: Vec::new(),
            labels: Default::default(),
            param_oids: Vec::new(),
            engine_sql: None,
            retyped: 0,
            param_types: Vec::new(),
            long_data: HashMap::new(),
            _kept: kept,
            long_kept: None,
        };
        let mut columns: Vec<MyColumn> = Vec::new();
        // About another database's tables, or about a database a `?` names:
        // run as text at each execute, in the database it is then about.
        let elsewhere = match self.other_database(&tokens) {
            Ok(other) => {
                other.is_some()
                    || super::databases::filtered_by_parameter(&tokens)
                    || reports::answered_here(&tokens)
                    || super::routine::select_into(&tokens).is_some()
            }
            Err(e) => {
                self.err(&e);
                return Ok(());
            }
        };
        // `@v` and `@@v` are read at each execute in MySQL; their values are
        // written into the translation, so such a statement is translated
        // again at each execute rather than prepared on the engine.
        // So is a full-text search string bound to a `?`: the query it
        // means is made from its text (`fulltext::expression`).
        let reads_variables = tokens
            .iter()
            .any(|t| matches!(t.tok, Tok::UserVar(_) | Tok::SysVar(_)))
            || super::fulltext::binds_search_string(&tokens)
            // `information_schema.columns ... table_name = ?`: its rows are
            // built for the table the value names (`columns_scope`).
            || columns_scope(&tokens) == Some(ColumnsScope::Unbound);
        // A system view is a list of rows made for the statement: described
        // on the engine for its columns, and made again at each execute.
        let lists = tokens.windows(2).any(|w| w[1].is_op(".") && w[0].ident().is_some_and(super::databases::is_system));
        if matches!(action, Action::Data) && !elsewhere {
            self.load_on_update(&tokens).await;
            self.load_names(&tokens).await;
            self.load_columns_view(&tokens).await;
            if let Err(e) = self.load_system_views(&tokens).await {
                self.err(&e);
                return Ok(());
            }
            self.labels = reports::labels_of(&tokens);
            // A `*` over a table with declared spellings is spelled out by
            // the translation, which DDL can make stale (a renamed column):
            // translated again at each execute, as MySQL re-prepares.
            let respelled = tokens.iter().any(|t| t.is_op("*"))
                && tokens.iter().any(|t| t.ident().is_some_and(|i| self.names.contains_key(&i.to_lowercase())));
            prepared.keyless = translate::keyless_write(&tokens, &*self);
            let id_params = if params > 0 { translate::auto_increment_parameters(&tokens, self) } else { Vec::new() };
            let mut forward = match self.translated(sql, tokens, true) {
                Ok(f) => f,
                Err(e) => {
                    self.err(&e);
                    return Ok(());
                }
            };
            self.leave_out_id(&mut forward).await;
            prepared.kind = forward.kind.clone();
            prepared.id_params = id_params;
            if forward.statements.len() == 1
                && forward.found_rows.is_none()
                && forward.kind != Kind::Ddl
                && !reads_variables
                && !respelled
            {
                let name = format!("my{}_{}", self.conn_id, id);
                let b = self.bridge();
                b.parse(&name, &forward.statements[0], &[]);
                b.describe(b'S', &name);
                b.sync();
                let mut error = None;
                let mut oids = Vec::new();
                let mut fields = Vec::new();
                loop {
                    let frame = match self.bridge().next().await {
                        Err(_) if error.is_some() => break,
                        read => read?,
                    };
                    match frame.tag {
                        b'E' if error.is_none() => error = Some(PgNotice::parse(frame.body)),
                        b't' => {
                            let body = frame.body;
                            let n = i16::from_be_bytes([body[0], body[1]]).max(0) as usize;
                            oids = (0..n)
                                .map(|k| {
                                    u32::from_be_bytes(
                                        body[2 + k * 4..6 + k * 4].try_into().unwrap(),
                                    )
                                })
                                .collect();
                        }
                        b'T' => fields = parse_row_description(frame.body)?,
                        b'Z' => break,
                        _ => {}
                    }
                }
                match error {
                    None if lists => {
                        let b = self.bridge();
                        b.close(b'S', &name);
                        b.sync();
                        self.drain_to_ready().await?;
                        if forward.kind == Kind::Query {
                            columns = self.describe_fields(&fields);
                        }
                    }
                    None => {
                        prepared.engine_name = Some(name);
                        prepared.engine_sql = Some(self.kept.text(&database, &forward.statements[0]));
                        prepared.param_oids = oids;
                        if forward.kind == Kind::Query {
                            columns = self.describe_fields(&fields);
                        }
                    }
                    // A statement the engine cannot prepare is run as text
                    // at each execute; a statement that is simply wrong is
                    // refused now, as MySQL refuses it.
                    Some(e) if matches!(e.code.as_str(), "0A000" | "XX000" | "42P18" | "42804") => {
                    }
                    Some(e) => {
                        self.err(&results::error_from_engine(&e));
                        return Ok(());
                    }
                }
            }
        }
        // COM_STMT_PREPARE_OK
        let mut p = vec![0u8];
        p.extend_from_slice(&id.to_le_bytes());
        p.extend_from_slice(&(columns.len() as u16).to_le_bytes());
        p.extend_from_slice(&(params as u16).to_le_bytes());
        p.push(0);
        p.extend_from_slice(&0u16.to_le_bytes());
        self.io.packet(&p);
        let schema = self.database_name().to_string();
        if params > 0 {
            for _ in 0..params {
                let mut c = MyColumn::text("?");
                c.charset = results::CHARSET_BINARY;
                results::write_column(&mut self.io, &schema, &c);
            }
            if !self.deprecate_eof() {
                let status = self.status(false);
                results::write_eof(&mut self.io, status, 0);
            }
        }
        if !columns.is_empty() {
            for c in &columns {
                results::write_column(&mut self.io, &schema, c);
            }
            if !self.deprecate_eof() {
                let status = self.status(false);
                results::write_eof(&mut self.io, status, 0);
            }
        }
        prepared.labels = std::mem::take(&mut self.labels);
        self.statements.insert(id, prepared);
        Ok(())
    }

    async fn com_execute(&mut self, body: &[u8]) -> io::Result<()> {
        let mut r = Reader::new(body);
        let id = r.u32().unwrap_or(0);
        let Some(mut prepared) = self.statements.remove(&id) else {
            self.err(&MyError::new(
                1243,
                "HY000",
                format!("Unknown prepared statement handler ({id}) given to mysqld_stmt_execute"),
            ));
            return Ok(());
        };
        let cursor = body.get(4).is_some_and(|f| f & CURSOR_TYPE_READ_ONLY != 0);
        let values = match decode_params(&mut r, &mut prepared) {
            Ok(v) => v,
            Err(e) => {
                self.statements.insert(id, prepared);
                self.err(&e);
                return Ok(());
            }
        };
        prepared.long_data.clear();
        prepared.long_kept = None;
        self.warnings.clear();
        if prepared.keyless && translate::safe_updates(&*self) {
            self.statements.insert(id, prepared);
            self.err(&translate::unsafe_update());
            return Ok(());
        }
        match self.retype_for_numbers(&mut prepared, &values).await {
            Ok(None) => {}
            Ok(Some(ended)) => {
                self.statements.insert(id, prepared);
                self.err(&results::error_from_engine(&ended));
                return Ok(());
            }
            Err(e) => {
                self.statements.insert(id, prepared);
                return Err(e);
            }
        }
        self.cursors.remove(&id);
        if cursor && prepared.kind == Kind::Query {
            self.labels = std::mem::take(&mut prepared.labels);
            let r = self.open_cursor(id, &prepared, values).await;
            prepared.labels = std::mem::take(&mut self.labels);
            self.statements.insert(id, prepared);
            if let Err(e) = r {
                self.err(&e);
            }
            return Ok(());
        }
        // NULL or 0 for the AUTO_INCREMENT column asks for the next id,
        // which the statement prepared with a value there cannot say.
        let next_id = prepared.id_params.iter().any(|k| {
            values.get(*k).is_some_and(|v| match v {
                None => true,
                Some(ParamValue::Text(t) | ParamValue::Num(t)) => t.is_empty() || t == "0",
                Some(ParamValue::Bytes(b)) => b.is_empty() || b == b"0",
            })
        });
        match &prepared.engine_name {
            Some(name) if !next_id => {
                let name = name.clone();
                let params: Vec<(i16, Option<Vec<u8>>)> = values
                    .into_iter()
                    .enumerate()
                    .map(|(k, v)| {
                        let oid = prepared.param_oids.get(k).copied().unwrap_or(0);
                        match v {
                            None => (0, None),
                            Some(ParamValue::Bytes(b)) if oid == 17 => (1, Some(b)),
                            // A binary string for a number: a BIT value.
                            Some(ParamValue::Bytes(b)) if matches!(oid, 16 | 20 | 21 | 23) => {
                                let n = translate::number_of_bytes(&b);
                                let n = n.map(|n| if oid == 16 { u64::from(n != 0) } else { n });
                                (0, Some(n.map_or(b, |n| n.to_string().into_bytes())))
                            }
                            Some(ParamValue::Bytes(b)) => (0, Some(b)),
                            Some(ParamValue::Text(t) | ParamValue::Num(t)) => (0, Some(t.into_bytes())),
                        }
                    })
                    .collect();
                let forward = Forward {
                    statements: Vec::new(),
                    kind: prepared.kind.clone(),
                    found_rows: None,
                    params: prepared.params,
                    deferred: Vec::new(),
                    system: Vec::new(),
                };
                self.labels = std::mem::take(&mut prepared.labels);
                self.forward(forward, false, Rows::Binary, Some((&name, params)))
                    .await?;
                prepared.labels = std::mem::take(&mut self.labels);
            }
            _ => {
                // Run as text with the values in place of the `?`s.
                let mode = self.mode();
                let read = self.reading(prepared.sql.len(), || {
                    lex::lex(&prepared.sql, mode).map_err(|e| MyError::syntax(e.0))
                });
                let tokens = match read {
                    Ok(t) => t,
                    Err(e) => {
                        self.statements.insert(id, prepared);
                        self.err(&e);
                        return Ok(());
                    }
                };
                // `CREATE TABLE … SELECT ?`: the column has the type bound.
                let makes = {
                    use crate::sqlcompat::kw;
                    kw(&tokens, 0, "CREATE") && (kw(&tokens, 1, "TABLE") || kw(&tokens, 2, "TABLE"))
                };
                let tokens = if makes {
                    let types = &prepared.param_types;
                    crate::sqlcompat::typed_outputs(tokens, false, |t, given| made_column(t, given, types, &values))
                } else {
                    tokens
                };
                let tokens: Vec<Token> = tokens
                    .into_iter()
                    .map(|t| match t.tok {
                        Tok::Param(k) => match values.get(k) {
                            Some(Some(ParamValue::Text(text))) => {
                                Token::new(Tok::Str(text.clone().into_bytes()))
                            }
                            Some(Some(ParamValue::Num(n))) => Token::new(num_token(n)),
                            Some(Some(ParamValue::Bytes(b))) => Token::new(Tok::Str(b.clone())),
                            _ => Token::word("NULL"),
                        },
                        _ => t,
                    })
                    .collect();
                let sql = prepared.sql.clone();
                self.statement(&sql, tokens, false, Rows::Binary).await?;
            }
        }
        self.statements.insert(id, prepared);
        Ok(())
    }
}

/// LOAD DATA LOCAL INFILE: the client sends the file; its records are
/// inserted as they arrive, in one transaction.
impl Session {
    async fn load_data(&mut self, tokens: &[Token], more: bool) -> io::Result<bool> {
        let spec = match super::load::parse(tokens) {
            Ok(s) => s,
            Err(e) => {
                self.err(&e);
                return Ok(false);
            }
        };
        if !spec.local {
            self.err(&MyError::new(
                1290,
                "HY000",
                "The MySQL server is running with the --secure-file-priv option so it cannot execute this statement",
            ));
            return Ok(false);
        }
        if self.caps & CLIENT_LOCAL_FILES == 0 {
            self.err(&MyError::new(
                3948,
                "42000",
                "Loading local data is disabled; this must be enabled on both the client and server sides",
            ));
            return Ok(false);
        }
        let table = self
            .temp_tables
            .get(&spec.table)
            .cloned()
            .unwrap_or_else(|| spec.table.clone());
        let database = self.bridge().database.clone();
        let all = translate::table_columns(&database, &table);
        // Ask for the file.
        let mut ask = vec![0xfb];
        ask.extend_from_slice(spec.file.as_bytes());
        self.io.packet(&ask);
        self.io.flush().await?;

        let mut failed = match &all {
            Some(_) => None,
            None => Some(MyError::new(
                1146,
                "42S02",
                format!(
                    "Table '{}.{}' doesn't exist",
                    self.database_name(),
                    spec.table
                ),
            )),
        };
        let all = all.unwrap_or_default();
        let targets: Vec<Option<String>> = match &spec.columns {
            Some(c) => c.clone(),
            None => all.iter().cloned().map(Some).collect(),
        };
        if failed.is_none() {
            if let Some(bad) = targets.iter().flatten().find(|c| !all.contains(c)) {
                failed = Some(MyError::new(
                    1054,
                    "42S22",
                    format!("Unknown column '{bad}' in 'field list'"),
                ));
            }
        }
        let columns: Vec<String> = targets.iter().flatten().cloned().collect();
        let in_block = self.bridge().in_block();
        let autocommit = self.autocommit();
        if failed.is_none() {
            let begin = if in_block {
                "SAVEPOINT rdb_mysql_load".to_string()
            } else {
                self.begin_sql(None, None)
            };
            if let Err(e) = self.silent(&begin).await {
                failed = Some(results::error_from_engine(&e));
            }
        }
        let began = failed.is_none();
        // One statement, all of the file included: its time, a KILL and the
        // client leaving end it.
        let whole = began && self.bridge().begin_whole();
        if whole {
            let text = self.registered.query.lock().clone().unwrap_or_else(|| "LOAD DATA".to_string());
            self.bridge().doing(text.as_bytes());
        }
        let mut open = began;
        // A record has a slot for each column, of which a statement takes
        // 65535.
        let at_once = (60_000 / columns.len().max(1)).clamp(1, 1000);
        let mut reader = super::load::Reader::new(spec.format.clone(), spec.ignore_lines, targets.len());
        let mut pending: Vec<Vec<Option<Vec<u8>>>> = Vec::new();
        let mut pending_bytes = 0usize;
        // What is here of the file, once it is much.
        let mut held = crate::core::large_memory::Growth::default();
        let (mut records, mut inserted) = (0u64, 0u64);
        loop {
            // Every packet is read, an error or not: the client sends the
            // whole file and then an empty packet.
            let chunk = self.loaded_packet(open).await?;
            let done = chunk.is_empty();
            if failed.is_none() {
                // What came, and the values made of it.
                let here = (reader.held() + chunk.len()) as u64 * 2;
                if reader.held() + chunk.len() > super::load::LONGEST_LINE + (64 << 20) {
                    failed = Some(MyError::new(1105, "HY000", "a line of the file is longer than 1 GB"));
                } else if let Err(why) = held.reach(here) {
                    failed = Some(MyError::new(1041, "HY000", why));
                } else {
                    reader.feed(&chunk);
                }
            }
            drop(chunk);
            while failed.is_none() {
                if let Err(e) = self.step().await {
                    failed = Some(e);
                    break;
                }
                let rows = reader.records(done, at_once - pending.len());
                records += rows.len() as u64;
                pending_bytes += rows.iter().flatten().flatten().map(Vec::len).sum::<usize>();
                pending.extend(rows);
                let more = pending.len() == at_once;
                if more || pending_bytes >= 4 << 20 || (done && !pending.is_empty()) {
                    let batch = std::mem::take(&mut pending);
                    pending_bytes = 0;
                    match self
                        .insert_loaded(
                            &database,
                            &table,
                            &targets,
                            &columns,
                            &spec.duplicates,
                            batch,
                        )
                        .await
                    {
                        Ok(n) => inserted += n,
                        Err(e) => failed = Some(e),
                    }
                }
                if !more {
                    break;
                }
            }
            if failed.is_some() {
                // Undone now: the client may go on sending for long, and
                // nothing is kept or locked for it meanwhile.
                reader = super::load::Reader::new(Default::default(), 0, 1);
                pending = Vec::new();
                held = Default::default();
                if std::mem::take(&mut open) {
                    // Undone also when the statement was stopped.
                    let _ = self.bridge().over();
                    if in_block {
                        let _ = self.silent("ROLLBACK TO SAVEPOINT rdb_mysql_load").await;
                        let _ = self.silent("RELEASE SAVEPOINT rdb_mysql_load").await;
                    } else {
                        let _ = self.silent("ROLLBACK").await;
                    }
                }
            } else if reader.held() == 0 && pending.is_empty() {
                held = Default::default();
            }
            if done {
                break;
            }
        }
        if whole {
            self.bridge().end_whole();
        }
        if open {
            let end = match (in_block, autocommit) {
                (true, _) => Some("RELEASE SAVEPOINT rdb_mysql_load"),
                (false, true) => Some("COMMIT"),
                (false, false) => None,
            };
            if let Some(end) = end
                && let Err(e) = self.silent(end).await
            {
                failed = Some(results::error_from_engine(&e));
            }
        }
        if let Some(e) = failed {
            self.err(&e);
            return Ok(false);
        }
        self.row_count = inserted as i64;
        let skipped = records.saturating_sub(inserted);
        let info = format!("Records: {records}  Deleted: 0  Skipped: {skipped}  Warnings: 0");
        let status = self.status(more);
        let warnings = self.warnings.len() as u16;
        results::write_ok(&mut self.io, inserted, 0, status, warnings, &info, false);
        Ok(true)
    }

    /// The next packet of the file. A client that sends nothing until the
    /// statement's time is over ends its connection, as MySQL's
    /// `net_read_timeout` does: what it wrote is locked until then.
    async fn loaded_packet(&mut self, open: bool) -> io::Result<Vec<u8>> {
        const LOOK: std::time::Duration = std::time::Duration::from_millis(250);
        let read = self.io.read();
        tokio::pin!(read);
        loop {
            if let Ok(read) = tokio::time::timeout(LOOK, &mut read).await {
                return read;
            }
            if open
                && let Some(bridge) = self.bridge.as_mut()
                && let Err(why) = bridge.look()
            {
                return Err(io::Error::new(io::ErrorKind::TimedOut, why.message));
            }
        }
    }

    /// One batch of a LOAD DATA's records as one INSERT.
    async fn insert_loaded(
        &mut self,
        database: &Arc<Database>,
        table: &str,
        targets: &[Option<String>],
        columns: &[String],
        duplicates: &super::load::Duplicates,
        rows: Vec<Vec<Option<Vec<u8>>>>,
    ) -> Result<u64, MyError> {
        use super::load::Duplicates;
        let target = translate::conflict_target(database, table, Some(columns));
        // REPLACE: a later record of the same key replaces an earlier one,
        // which one INSERT … ON CONFLICT DO UPDATE cannot do: the batch keeps
        // each key's last record.
        let rows = if *duplicates == Duplicates::Replace && !target.trim().is_empty() {
            let keys: Vec<usize> = target
                .trim()
                .trim_start_matches('(')
                .trim_end_matches(')')
                .split(',')
                .filter_map(|k| {
                    let k = k.trim().trim_matches('"').to_string();
                    let field = targets
                        .iter()
                        .position(|t| t.as_deref() == Some(k.as_str()))?;
                    Some(field)
                })
                .collect();
            let key_of = |row: &Vec<Option<Vec<u8>>>| -> Vec<Option<Vec<u8>>> {
                keys.iter()
                    .map(|&k| row.get(k).cloned().flatten())
                    .collect()
            };
            let mut last = HashMap::new();
            for (n, row) in rows.iter().enumerate() {
                last.insert(key_of(row), n);
            }
            rows.into_iter()
                .enumerate()
                .filter(|(n, row)| last.get(&key_of(row)) == Some(n))
                .map(|(_, r)| r)
                .collect()
        } else {
            rows
        };
        let mut values = Vec::with_capacity(rows.len());
        let mut bound: Vec<(i16, Option<Vec<u8>>)> = Vec::with_capacity(rows.len() * columns.len());
        for row in rows {
            let mut slots = Vec::with_capacity(columns.len());
            // Fields to their columns; `@variables` dropped; a missing
            // field NULL, extra ones ignored.
            let mut fields = row.into_iter();
            for target in targets {
                let field = fields.next().unwrap_or(None);
                if target.is_some() {
                    bound.push((0, field));
                    slots.push(format!("${}", bound.len()));
                }
            }
            values.push(format!("({})", slots.join(", ")));
        }
        let cols = columns
            .iter()
            .map(|c| crate::sqlcompat::ident_sql(c))
            .collect::<Vec<_>>()
            .join(", ");
        let on_conflict = match duplicates {
            Duplicates::Error => String::new(),
            Duplicates::Ignore => format!(" ON CONFLICT{target} DO NOTHING"),
            Duplicates::Replace => format!(
                " ON CONFLICT{target} DO UPDATE SET {}",
                columns
                    .iter()
                    .map(|c| format!("{0} = excluded.{0}", crate::sqlcompat::ident_sql(c)))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        };
        let sql = format!(
            "INSERT INTO {} ({cols}) VALUES {}{on_conflict}",
            crate::sqlcompat::ident_sql(table),
            values.join(", ")
        );
        let b = self.bridge();
        let oids = vec![0u32; bound.len()];
        b.parse("", &sql, &oids);
        let refs: Vec<(i16, Option<&[u8]>)> =
            bound.iter().map(|(f, v)| (*f, v.as_deref())).collect();
        b.bind("", "", &refs, &[0]);
        b.execute("", 0);
        b.sync();
        let mut error = None;
        let mut tag = String::new();
        loop {
            let frame = match b.next().await {
                Err(_) if error.is_some() => break,
                read => read.map_err(|e| MyError::new(2013, "HY000", e.to_string()))?,
            };
            match frame.tag {
                b'E' if error.is_none() => error = Some(PgNotice::parse(frame.body)),
                b'C' => {
                    tag =
                        String::from_utf8_lossy(frame.body.strip_suffix(&[0]).unwrap_or(frame.body))
                            .into_owned()
                }
                b'Z' => break,
                _ => {}
            }
        }
        match error {
            Some(e) => Err(results::error_from_engine(&e)),
            None => Ok(tag_count(&tag).unwrap_or(0)),
        }
    }
}

impl Session {
    /// Prepares `prepared`'s engine statement again when a number the client
    /// bound (`ParamValue::Num`) stands where the engine inferred text: a
    /// placeholder whose position named no column (`ABS(?)`, `COALESCE(?,
    /// x.a)`, `? + 1`). The engine declares such a parameter text, so the
    /// number was inlined quoted and the statement refused ("abs is not
    /// defined for STRING", "COALESCE types text and integer") where the
    /// same statement sent as text ran. Declared `int8` (`numeric` for a
    /// fraction) it is inlined as the bare number, as the text path writes
    /// it (`num_token`). A fraction where the type is a whole number's, a
    /// column's or an earlier value's, makes it `numeric` too: `? * 2` run
    /// with 5 and then with 2.5 read the second as `2.5::bigint`, 3. Once per
    /// change of types: the new types are the statement's from then on.
    /// `Some` is the error the session ended with.
    async fn retype_for_numbers(
        &mut self,
        prepared: &mut Prepared,
        values: &[Option<ParamValue>],
    ) -> io::Result<Option<PgNotice>> {
        let (Some(name), Some(sql)) = (prepared.engine_name.clone(), prepared.engine_sql.clone()) else {
            return Ok(None);
        };
        let mut declared = prepared.param_oids.clone();
        let mut changed = false;
        for (k, v) in values.iter().enumerate() {
            if let (Some(ParamValue::Num(n)), Some(oid)) = (v, declared.get_mut(k))
                && matches!(*oid, 0 | 20 | 21 | 23 | 25 | 1042 | 1043)
            {
                let whole = n.parse::<i64>().is_ok();
                if whole && matches!(*oid, 20 | 21 | 23) {
                    continue;
                }
                *oid = if whole { 20 } else { 1700 };
                changed = true;
            }
        }
        if !changed {
            return Ok(None);
        }
        prepared.retyped += 1;
        let renamed = format!("{name}_n{}", prepared.retyped);
        let b = self.bridge();
        b.parse(&renamed, &sql, &declared);
        b.describe(b'S', &renamed);
        b.sync();
        let mut refused = None;
        let mut oids = Vec::new();
        loop {
            let frame = match self.bridge().next().await {
                Err(_) if refused.is_some() => return Ok(refused),
                read => read?,
            };
            match frame.tag {
                b'E' if refused.is_none() => refused = Some(PgNotice::parse(frame.body)),
                b't' => {
                    let body = frame.body;
                    let n = i16::from_be_bytes([body[0], body[1]]).max(0) as usize;
                    oids = (0..n)
                        .map(|k| u32::from_be_bytes(body[2 + k * 4..6 + k * 4].try_into().unwrap()))
                        .collect();
                }
                b'Z' => break,
                _ => {}
            }
        }
        // Refused with the new types: the statement stays as it was, and
        // this execute runs it so.
        if refused.is_some() {
            return Ok(None);
        }
        let b = self.bridge();
        b.close(b'S', &name);
        b.sync();
        self.drain_to_ready().await?;
        prepared.engine_name = Some(renamed);
        prepared.param_oids = oids;
        Ok(None)
    }
}

/// Cursors: COM_STMT_EXECUTE with CURSOR_TYPE_READ_ONLY answers the columns
/// and holds the rows, which COM_STMT_FETCH sends a number at a time.
impl Session {
    async fn open_cursor(
        &mut self,
        id: u32,
        prepared: &Prepared,
        values: Vec<Option<ParamValue>>,
    ) -> Result<(), MyError> {
        let (columns, rows) = match &prepared.engine_name {
            Some(name) => {
                let params: Vec<(i16, Option<Vec<u8>>)> = values
                    .into_iter()
                    .enumerate()
                    .map(|(k, v)| {
                        let oid = prepared.param_oids.get(k).copied().unwrap_or(0);
                        match v {
                            None => (0, None),
                            Some(ParamValue::Bytes(b)) if oid == 17 => (1, Some(b)),
                            // A binary string for a number: a BIT value.
                            Some(ParamValue::Bytes(b)) if matches!(oid, 16 | 20 | 21 | 23) => {
                                let n = translate::number_of_bytes(&b);
                                let n = n.map(|n| if oid == 16 { u64::from(n != 0) } else { n });
                                (0, Some(n.map_or(b, |n| n.to_string().into_bytes())))
                            }
                            Some(ParamValue::Bytes(b)) => (0, Some(b)),
                            Some(ParamValue::Text(t) | ParamValue::Num(t)) => (0, Some(t.into_bytes())),
                        }
                    })
                    .collect();
                let b = self.bridge();
                let refs: Vec<(i16, Option<&[u8]>)> =
                    params.iter().map(|(f, v)| (*f, v.as_deref())).collect();
                b.bind("", name, &refs, &[0]);
                b.describe(b'P', "");
                b.execute("", 0);
                b.sync();
                let (fields, rows) = self.held_rows().await?;
                (self.describe_fields(&fields), rows)
            }
            None => {
                let mode = self.mode();
                let tokens = self.reading(prepared.sql.len(), || {
                    lex::lex(&prepared.sql, mode).map_err(|e| MyError::syntax(e.0))
                })?;
                let tokens: Vec<Token> = tokens
                    .into_iter()
                    .map(|t| match t.tok {
                        Tok::Param(k) => match values.get(k) {
                            Some(Some(ParamValue::Text(text))) => {
                                Token::new(Tok::Str(text.clone().into_bytes()))
                            }
                            Some(Some(ParamValue::Num(n))) => Token::new(num_token(n)),
                            Some(Some(ParamValue::Bytes(b))) => Token::new(Tok::Str(b.clone())),
                            _ => Token::word("NULL"),
                        },
                        _ => t,
                    })
                    .collect();
                // In the database it is about, as `Self::statement` runs it.
                match self.other_database(&tokens)? {
                    None => self.cursor_rows(&prepared.sql, tokens).await?,
                    Some(database) => {
                        self.may_leave(&database, &tokens).await?;
                        let home = self.enter_database(&database).await?;
                        let read = self.cursor_rows(&prepared.sql, tokens).await;
                        self.leave_database(home).await;
                        read?
                    }
                }
            }
        };
        let schema = self.database_name().to_string();
        let at = self.io.begin();
        put_lenenc_int(self.io.buf(), columns.len() as u64);
        self.io.end(at);
        for c in &columns {
            results::write_column(&mut self.io, &schema, c);
        }
        let status = self.status(false) | SERVER_STATUS_CURSOR_EXISTS;
        let warnings = self.warnings.len() as u16;
        if self.deprecate_eof() {
            results::write_ok(&mut self.io, 0, 0, status, warnings, "", true);
        } else {
            results::write_eof(&mut self.io, status, warnings);
        }
        self.cursors.insert(id, (columns, rows));
        Ok(())
    }

    /// The columns and rows of a cursor's query that is run as text.
    async fn cursor_rows(
        &mut self,
        sql: &[u8],
        tokens: Vec<Token>,
    ) -> Result<(Vec<MyColumn>, HeldWire), MyError> {
        let tokens = self.rename_temp_references(tokens);
        self.load_columns_view(&tokens).await;
        self.load_system_views(&tokens).await?;
        let forward = self.translated(sql, tokens, false)?;
        let sql = forward.statements.last().cloned().unwrap_or_default();
        self.bridge().query(&sql);
        let (fields, rows) = self.held_rows().await?;
        Ok((self.describe_fields(&fields), rows))
    }

    /// The answer to what the engine was just sent, its rows kept for the
    /// client to fetch: in a temporary file, past the first of them.
    async fn held_rows(&mut self) -> Result<(Vec<PgField>, HeldWire), MyError> {
        let mut rows = HeldWire::new(self.database());
        let b = self.bridge();
        let mut error = None;
        let mut fields = Vec::new();
        let mut kept = Ok(());
        loop {
            let frame = match b.next().await {
                Err(_) if error.is_some() => break,
                read => read.map_err(|e| MyError::new(2013, "HY000", e.to_string()))?,
            };
            match frame.tag {
                b'E' if error.is_none() => error = Some(PgNotice::parse(frame.body)),
                b'T' => fields = parse_row_description(frame.body).unwrap_or_default(),
                // After a failure the rest is read all the same, so that the
                // connection is at its next answer.
                b'D' if kept.is_ok() => kept = rows.push_row(frame.body),
                b'Z' => break,
                _ => {}
            }
        }
        if let Some(e) = error {
            return Err(results::error_from_engine(&e));
        }
        // Neither a file nor memory for them.
        kept.map_err(|message| {
            results::error_from_engine(&PgNotice { code: "53200".into(), message, ..Default::default() })
        })?;
        Ok((fields, rows))
    }

    async fn com_fetch(&mut self, body: &[u8]) -> io::Result<()> {
        let mut r = Reader::new(body);
        let id = r.u32().unwrap_or(0);
        let n = r.u32().unwrap_or(0).max(1) as usize;
        log::debug!("COM_STMT_FETCH statement {id}: {n} rows");
        let Some((columns, mut rows)) = self.cursors.remove(&id) else {
            self.err(&MyError::new(
                1421,
                "HY000",
                format!("The statement ({id}) has no open cursor."),
            ));
            return Ok(());
        };
        for _ in 0..n {
            let cells = match rows.next() {
                Ok(Some(row)) => data_row_cells(&row[5..]).map_err(|e| e.to_string()),
                Ok(None) => break,
                Err(e) => Err(e),
            };
            let sent = cells.and_then(|cells| results::write_binary_row(&mut self.io, &columns, &cells));
            // The cursor is closed: a row of it cannot be sent.
            if let Err(e) = sent {
                self.err(&not_kept(e));
                return Ok(());
            }
            if self.io.pending() > 64 * 1024 {
                self.limit_writes();
                self.io.flush().await?;
            }
        }
        let mut status = self.status(false) | SERVER_STATUS_CURSOR_EXISTS;
        if rows.left() == 0 {
            status |= SERVER_STATUS_LAST_ROW_SENT;
        }
        let warnings = self.warnings.len() as u16;
        if self.deprecate_eof() {
            results::write_ok(&mut self.io, 0, 0, status, warnings, "", true);
        } else {
            results::write_eof(&mut self.io, status, warnings);
        }
        if rows.left() > 0 {
            self.cursors.insert(id, (columns, rows));
        }
        Ok(())
    }
}

/// A cursor's rows could not be read again or sent.
fn not_kept(message: String) -> MyError {
    MyError::new(1105, "HY000", message)
}

/// A block of a running procedure: its variables, cursors and handlers.
#[derive(Default)]
struct ProcScope {
    vars: HashMap<String, Value>,
    /// What each of `vars` is declared.
    types: HashMap<String, super::routine::VarType>,
    cursors: HashMap<String, (Vec<Token>, Option<std::collections::VecDeque<Vec<Value>>>)>,
    handlers: Vec<(bool, Vec<super::routine::Condition>, super::routine::S)>,
}

struct ProcCtx {
    /// The definition's text, which the body's tokens point into.
    text: Vec<u8>,
    scopes: Vec<ProcScope>,
    rows: Rows,
    /// MySQL's strict mode: a value its variable cannot hold is an error.
    strict: bool,
    /// The error a handler is running for (RESIGNAL).
    handling: Option<MyError>,
    /// For each handler running, the scopes from its own to the innermost
    /// when it began: their handlers are not for its errors, as in MySQL (one
    /// that failed called itself for ever).
    passed: Vec<std::ops::Range<usize>>,
}

/// How a procedure statement ended.
enum Ctl {
    Next,
    Leave(String),
    Iterate(String),
    /// An EXIT handler ran: leave the block at this scope depth.
    Exit(usize),
    /// An error no handler took.
    Fail(MyError),
    /// An error that was already sent (its output could not be taken back).
    Sent,
}

fn value_of_cell(oid: u32, text: Option<String>) -> Value {
    match text {
        None => Value::Null,
        Some(v) if matches!(oid, 20 | 21 | 23) => {
            v.parse().map(Value::Int).unwrap_or(Value::Str(v))
        }
        Some(v) if oid == 16 => Value::Int((v == "t") as i64),
        // A DOUBLE is compared as a number too (`IF d < 30`).
        Some(v) if matches!(oid, 700 | 701) => Value::number(v),
        // A DECIMAL stays a number with its decimals.
        Some(v) if oid == 1700 => match Value::number(v) {
            Value::Int(n) => Value::Num(n.to_string()),
            other => other,
        },
        // As the client is shown it: bytes that are text, a time without its
        // zone. (A backslash is no plain byte to the engine that reads it back.)
        Some(v) => {
            let conv = match oid {
                17 => results::Conv::Bytea,
                1082 | 1114 => results::Conv::When,
                1184 | 1266 => results::Conv::Zoned,
                _ => return Value::Str(v),
            };
            let shown = String::from_utf8(results::text_value(conv, v.as_bytes()).into_owned());
            Value::Str(shown.ok().filter(|s| !s.contains(['\\', '\0'])).unwrap_or(v))
        }
    }
}

fn truthy(v: &Value) -> bool {
    match v {
        Value::Null => false,
        Value::Int(n) => *n != 0,
        // Its exponent makes no zero of it, and none of a zero.
        Value::Num(n) => n.bytes().take_while(|b| !matches!(b, b'e' | b'E')).any(|b| matches!(b, b'1'..=b'9')),
        Value::Str(s) => {
            let t = s.trim();
            t.parse::<f64>()
                .map(|f| f != 0.0)
                .unwrap_or(t == "t" || t.eq_ignore_ascii_case("true"))
        }
    }
}

/// A SQLSTATE that SIGNAL names, kept for the life of the process (MyError
/// holds a static one); the same state is kept once.
fn static_state(state: &str) -> &'static str {
    static STATES: std::sync::OnceLock<
        parking_lot::Mutex<std::collections::HashSet<&'static str>>,
    > = std::sync::OnceLock::new();
    let mut set = STATES.get_or_init(Default::default).lock();
    if let Some(s) = set.get(state) {
        return s;
    }
    let leaked: &'static str = Box::leak(state.to_string().into_boxed_str());
    set.insert(leaked);
    leaked
}

fn no_data() -> MyError {
    MyError::new(
        1329,
        "02000",
        "No data - zero rows fetched, selected, or processed",
    )
}

/// Stored procedures: CREATE / DROP / CALL / SHOW, and the interpreter that
/// runs their bodies. A CALL answers with the result sets of the body's
/// queries, then an OK; the OKs of the statements inside are not sent.
impl Session {
    async fn routine_statement(
        &mut self,
        sql: &[u8],
        tokens: &[Token],
        more: bool,
        rows_mode: Rows,
    ) -> Option<io::Result<bool>> {
        use crate::sqlcompat::kw;
        let def = match kw(tokens, 0, "CREATE") {
            true => self.reading(tokens.len() * 4, || super::routine::parse_create(tokens).transpose()).transpose(),
            false => None,
        };
        if let Some(def) = def {
            return Some(match def {
                Ok(d) => self.define_procedure(sql, tokens, d, more).await,
                Err(e) => {
                    self.err(&e);
                    Ok(false)
                }
            });
        }
        if kw(tokens, 0, "DROP") && (kw(tokens, 1, "PROCEDURE") || kw(tokens, 1, "FUNCTION")) {
            return Some(self.drop_procedure(tokens, more).await);
        }
        if kw(tokens, 0, "CALL") {
            return Some(self.call(tokens, more, rows_mode).await);
        }
        if kw(tokens, 0, "SHOW") && kw(tokens, 1, "PROCEDURE") && kw(tokens, 2, "STATUS") {
            let (_, filter) = admin::classify(tokens);
            return Some(self.show_procedures(filter, more, rows_mode).await);
        }
        if kw(tokens, 0, "SHOW") && kw(tokens, 1, "CREATE") && kw(tokens, 2, "PROCEDURE") {
            return Some(self.show_create_procedure(tokens, more, rows_mode).await);
        }
        None
    }

    /// `PREPARE name FROM 'text' | @var`, `EXECUTE name [USING @a, …]`,
    /// `{DEALLOCATE | DROP} PREPARE name`: MySQL's SQL-level prepared
    /// statements. EXECUTE runs the text with each `?` read from its USING
    /// variable, at the time of the EXECUTE.
    async fn sql_prepared_statement(&mut self, tokens: &[Token], more: bool, rows_mode: Rows) -> Option<io::Result<bool>> {
        use crate::sqlcompat::kw;
        let name_at = |i: usize| tokens.get(i).and_then(|t| t.ident()).map(str::to_lowercase);
        if kw(tokens, 0, "PREPARE") {
            let (Some(name), true) = (name_at(1), kw(tokens, 2, "FROM")) else {
                self.err(&MyError::syntax("You have an error in your SQL syntax: PREPARE name FROM 'statement'"));
                return Some(Ok(false));
            };
            let text = match tokens.get(3).map(|t| &t.tok) {
                Some(Tok::Str(s)) if tokens.len() == 4 => String::from_utf8_lossy(s).into_owned(),
                Some(Tok::UserVar(v)) if tokens.len() == 4 => self.user_variable(v).text().unwrap_or_else(|| "NULL".into()),
                _ => {
                    self.err(&MyError::syntax("You have an error in your SQL syntax: PREPARE name FROM 'statement'"));
                    return Some(Ok(false));
                }
            };
            // One statement, as MySQL's (1295 for several).
            let mode = self.mode();
            let one = self.reading(text.len(), || {
                let statements = lex::lex(text.as_bytes(), mode).map(super::routine::split).unwrap_or_default();
                match statements.as_slice() {
                    // One of these could be told to run itself.
                    [one] if runs_prepared(one) => {
                        Err(MyError::new(1295, "HY000", "This command is not supported in the prepared statement protocol yet"))
                    }
                    [_] => Ok(()),
                    _ => Err(MyError::new(1064, "42000", "You have an error in your SQL syntax in the prepared statement")),
                }
            });
            if let Err(e) = one {
                self.err(&e);
                return Some(Ok(false));
            }
            // The one it replaces is given back first.
            self.sql_prepared.remove(&name);
            let database = self.database_name().to_string();
            let text = self.kept.text(&database, &text);
            match self.kept.keep_statement(&database, crate::core::kept::statement_bytes(text.len(), 0), true, Some(&text)) {
                Ok(kept) => self.sql_prepared.insert(name, (text, kept)),
                Err(full) => {
                    self.err(&MyError::new(1461, "42000", full.message()));
                    return Some(Ok(false));
                }
            };
            self.ok_more(more);
            return Some(Ok(true));
        }
        if (kw(tokens, 0, "DEALLOCATE") || kw(tokens, 0, "DROP")) && kw(tokens, 1, "PREPARE") {
            let Some(name) = name_at(2) else { return None };
            if self.sql_prepared.remove(&name).is_none() {
                self.err(&MyError::new(1243, "HY000", format!("Unknown prepared statement handler ({name}) given to DEALLOCATE PREPARE")));
                return Some(Ok(false));
            }
            self.ok_more(more);
            return Some(Ok(true));
        }
        if kw(tokens, 0, "EXECUTE") {
            let name = name_at(1)?;
            if crate::core::stack_limit::low_for_a_statement() {
                self.err(&super::routine::too_deep());
                return Some(Ok(false));
            }
            let Some(text) = self.sql_prepared.get(&name).map(|(text, _)| text.clone()) else {
                self.err(&MyError::new(1243, "HY000", format!("Unknown prepared statement handler ({name}) given to EXECUTE")));
                return Some(Ok(false));
            };
            let mut using: Vec<String> = Vec::new();
            if tokens.len() > 2 {
                if !kw(tokens, 2, "USING") {
                    self.err(&MyError::syntax("You have an error in your SQL syntax: EXECUTE name [USING @var, …]"));
                    return Some(Ok(false));
                }
                for (k, t) in tokens[3..].iter().enumerate() {
                    match (&t.tok, k % 2) {
                        (Tok::UserVar(v), 0) => using.push(v.clone()),
                        (Tok::Op(o), 1) if o == "," => {}
                        _ => {
                            self.err(&MyError::syntax("You have an error in your SQL syntax: EXECUTE … USING takes @variables"));
                            return Some(Ok(false));
                        }
                    }
                }
            }
            // Kept as text, so its nesting is asked here.
            let mut body = match self.tokens_of(text.as_bytes()) {
                Ok(t) => super::routine::split(t).into_iter().next().unwrap_or_default(),
                Err(e) => {
                    self.err(&e);
                    return Some(Ok(false));
                }
            };
            let wanted = body.iter().filter(|t| matches!(t.tok, Tok::Param(_))).count();
            if wanted != using.len() {
                self.err(&MyError::new(1210, "HY000", "Incorrect arguments to EXECUTE"));
                return Some(Ok(false));
            }
            for t in body.iter_mut() {
                if let Tok::Param(i) = t.tok {
                    t.tok = Tok::UserVar(using[i].clone());
                }
            }
            return Some(Box::pin(self.statement(text.as_bytes(), body, more, rows_mode)).await);
        }
        None
    }

    fn has_routines(&mut self) -> bool {
        self.bridge()
            .database
            .has_table(super::routine::ROUTINE_TABLE)
    }

    async fn procedure_definition(&mut self, name: &str) -> Result<Option<String>, MyError> {
        if !self.has_routines() {
            return Ok(None);
        }
        let sql = format!(
            "SELECT definition FROM {} WHERE name = {} AND dialect = 'mysql'",
            super::routine::ROUTINE_TABLE,
            crate::sqlcompat::string_sql(name.as_bytes())
        );
        let (_, rows) = self
            .fetch_system(&sql)
            .await
            .map_err(|e| results::error_from_engine(&e))?;
        Ok(rows
            .into_iter()
            .next()
            .and_then(|r| r.into_iter().next().flatten()))
    }

    /// DDL commits what is open first, in MySQL.
    async fn implicit_commit(&mut self) -> Result<(), MyError> {
        if self.bridge().in_block() {
            self.silent("COMMIT")
                .await
                .map_err(|e| results::error_from_engine(&e))?;
        }
        Ok(())
    }

    /// Asks the session about a procedure of this front end's, or tells it
    /// (`routine_rights::front_end`).
    async fn procedure_rights(&mut self, asked: crate::core::rql::routine_rights::FrontEnd, name: &str) -> Result<(), MyError> {
        self.silent_system(&crate::core::rql::routine_rights::front_end(asked, "mysql", name))
            .await
            .map(|_| ())
            .map_err(|e| results::error_from_engine(&e))
    }

    /// Whether the session may run the body of procedure `name`, with its own
    /// rights: asked only where a tenancy policy is installed. A refusal
    /// leaves the client's transaction open, as an error does in MySQL.
    async fn may_run_procedure(&mut self, name: &str) -> Result<(), MyError> {
        if !crate::core::policy_hooks::installed() {
            return Ok(());
        }
        let guard = self.bridge().in_block();
        if guard {
            self.silent("SAVEPOINT rdb_mysql_call").await.map_err(|e| results::error_from_engine(&e))?;
        }
        let may = self.procedure_rights(crate::core::rql::routine_rights::FrontEnd::Run, name).await;
        if guard {
            if may.is_err() {
                let _ = self.silent("ROLLBACK TO SAVEPOINT rdb_mysql_call").await;
            }
            let _ = self.silent("RELEASE SAVEPOINT rdb_mysql_call").await;
        }
        may
    }

    async fn define_procedure(
        &mut self,
        sql: &[u8],
        tokens: &[Token],
        def: super::routine::ProcDef,
        more: bool,
    ) -> io::Result<bool> {
        use crate::core::rql::routine_rights::FrontEnd;
        let r: Result<(), MyError> = async {
            self.implicit_commit().await?;
            let start = tokens.first().map(|t| t.span.0).unwrap_or(0);
            let end = tokens
                .last()
                .map(|t| t.span.1)
                .unwrap_or(sql.len())
                .min(sql.len());
            let definition = String::from_utf8_lossy(&sql[start..end]).into_owned();
            self.procedure_rights(FrontEnd::Make, &def.name).await?;
            if !self.has_routines() {
                self.silent_system(super::routine::CREATE_ROUTINE_TABLE)
                    .await
                    .map_err(|e| results::error_from_engine(&e))?;
            }
            let lit = |s: &str| crate::sqlcompat::string_sql(s.as_bytes());
            let (_, rows) = self
                .fetch_system(&format!(
                    "SELECT dialect FROM {} WHERE name = {}",
                    super::routine::ROUTINE_TABLE,
                    lit(&def.name)
                ))
                .await
                .map_err(|e| results::error_from_engine(&e))?;
            if !rows.is_empty() {
                if def.if_not_exists {
                    self.warnings.push((
                        "Note".into(),
                        1304,
                        format!("PROCEDURE {} already exists", def.name),
                    ));
                    return Ok(());
                }
                return Err(MyError::new(
                    1304,
                    "42000",
                    format!("PROCEDURE {} already exists", def.name),
                ));
            }
            self.silent_system(&format!(
                "INSERT INTO {} (name, dialect, definition) VALUES ({}, 'mysql', {})",
                super::routine::ROUTINE_TABLE,
                lit(&def.name),
                lit(&definition)
            ))
            .await
            .map_err(|e| results::error_from_engine(&e))?;
            self.procedure_rights(FrontEnd::Own, &def.name).await
        }
        .await;
        match r {
            Ok(()) => {
                self.ok_more(more);
                Ok(true)
            }
            Err(e) => {
                self.err(&e);
                Ok(false)
            }
        }
    }

    async fn drop_procedure(&mut self, tokens: &[Token], more: bool) -> io::Result<bool> {
        use crate::core::rql::routine_rights::FrontEnd;
        use crate::sqlcompat::kw;
        let kind = if kw(tokens, 1, "FUNCTION") {
            "FUNCTION"
        } else {
            "PROCEDURE"
        };
        let if_exists = kw(tokens, 2, "IF") && kw(tokens, 3, "EXISTS");
        let mut at = if if_exists { 4 } else { 2 };
        if tokens.get(at + 1).is_some_and(|t| t.is_op(".")) {
            at += 2;
        }
        let name = tokens
            .get(at)
            .and_then(|t| t.ident())
            .unwrap_or("")
            .to_lowercase();
        let r: Result<u64, MyError> = async {
            self.implicit_commit().await?;
            if kind == "FUNCTION" || self.procedure_definition(&name).await?.is_none() {
                return Ok(0);
            }
            self.procedure_rights(FrontEnd::Change, &name).await?;
            let tag = self
                .silent_system(&format!(
                    "DELETE FROM {} WHERE name = {} AND dialect = 'mysql'",
                    super::routine::ROUTINE_TABLE,
                    crate::sqlcompat::string_sql(name.as_bytes())
                ))
                .await
                .map_err(|e| results::error_from_engine(&e))?;
            self.procedure_rights(FrontEnd::Forget, &name).await?;
            Ok(tag_count(&tag).unwrap_or(0))
        }
        .await;
        match r {
            Ok(0) if !if_exists => {
                let db = self.database_name().to_string();
                self.err(&MyError::new(
                    1305,
                    "42000",
                    format!("{kind} {db}.{name} does not exist"),
                ));
                Ok(false)
            }
            Ok(n) => {
                if n == 0 {
                    let db = self.database_name().to_string();
                    self.warnings.push((
                        "Note".into(),
                        1305,
                        format!("{kind} {db}.{name} does not exist"),
                    ));
                }
                self.ok_more(more);
                Ok(true)
            }
            Err(e) => {
                self.err(&e);
                Ok(false)
            }
        }
    }

    async fn show_procedures(
        &mut self,
        filter: Filter,
        more: bool,
        rows_mode: Rows,
    ) -> io::Result<bool> {
        let db = self.database_name().to_string();
        let mut names = Vec::new();
        if self.has_routines() {
            match self
                .fetch_system(&format!(
                    "SELECT name FROM {} WHERE dialect = 'mysql' ORDER BY name",
                    super::routine::ROUTINE_TABLE
                ))
                .await
            {
                Ok((_, rows)) => {
                    names = rows
                        .into_iter()
                        .filter_map(|r| r.into_iter().next().flatten())
                        .collect()
                }
                Err(e) => {
                    self.err(&results::error_from_engine(&e));
                    return Ok(false);
                }
            }
        }
        let cols = [
            "Db",
            "Name",
            "Type",
            "Definer",
            "Modified",
            "Created",
            "Security_type",
            "Comment",
            "character_set_client",
            "collation_connection",
            "Database Collation",
        ];
        let columns = cols.iter().map(|c| MyColumn::text(c)).collect();
        // LIKE filters on Name: the name goes first for the filter.
        let rows = names
            .into_iter()
            .map(|n| {
                vec![
                    Some(db.clone()),
                    Some(n),
                    Some("PROCEDURE".into()),
                    Some(format!("{}@%", self.user)),
                    Some("1970-01-01 00:00:00".into()),
                    Some("1970-01-01 00:00:00".into()),
                    Some("DEFINER".into()),
                    Some(String::new()),
                    Some("utf8mb4".into()),
                    Some("utf8mb4_bin".into()),
                    Some("utf8mb4_bin".into()),
                ]
            })
            .filter(|r| match &filter.like {
                Some(p) => admin::like_matches(p, r[1].as_deref().unwrap_or("")),
                None => true,
            })
            .collect();
        let filter = Filter {
            like: None,
            condition: filter.condition,
            database: None,
        };
        self.send_rows(columns, rows, filter, more, rows_mode).await
    }

    async fn show_create_procedure(
        &mut self,
        tokens: &[Token],
        more: bool,
        rows_mode: Rows,
    ) -> io::Result<bool> {
        let mut at = 3;
        if tokens.get(at + 1).is_some_and(|t| t.is_op(".")) {
            at += 2;
        }
        let name = tokens
            .get(at)
            .and_then(|t| t.ident())
            .unwrap_or("")
            .to_lowercase();
        match self.procedure_definition(&name).await {
            Ok(Some(def)) => {
                let columns = [
                    "Procedure",
                    "sql_mode",
                    "Create Procedure",
                    "character_set_client",
                    "collation_connection",
                    "Database Collation",
                ]
                .iter()
                .map(|c| MyColumn::text(c))
                .collect();
                let sql_mode = self
                    .vars
                    .get("sql_mode")
                    .and_then(|v| v.text())
                    .unwrap_or_default();
                let rows = vec![vec![
                    Some(name),
                    Some(sql_mode),
                    Some(def),
                    Some("utf8mb4".into()),
                    Some("utf8mb4_bin".into()),
                    Some("utf8mb4_bin".into()),
                ]];
                self.send_rows(columns, rows, Filter::default(), more, rows_mode)
                    .await
            }
            Ok(None) => {
                let db = self.database_name().to_string();
                self.err(&MyError::new(
                    1305,
                    "42000",
                    format!("PROCEDURE {db}.{name} does not exist"),
                ));
                Ok(false)
            }
            Err(e) => {
                self.err(&e);
                Ok(false)
            }
        }
    }

    /// A CALL is one statement, all it runs included: the time a statement
    /// has, a KILL and the client leaving end it, wherever it is.
    async fn call(&mut self, tokens: &[Token], more: bool, rows_mode: Rows) -> io::Result<bool> {
        let whole = self.bridge().begin_whole();
        if whole {
            let text = self.registered.query.lock().clone();
            // One prepared over the binary protocol has no text here.
            let text = text.unwrap_or_else(|| format!("CALL {}", tokens.get(1).and_then(|t| t.ident()).unwrap_or("")));
            self.bridge().doing(text.as_bytes());
        }
        let ran = self.call_procedure(tokens, more, rows_mode).await;
        if whole {
            self.bridge().end_whole();
        }
        ran
    }

    /// Between two steps of a procedure: the error when its CALL must stop.
    async fn step(&mut self) -> Result<(), MyError> {
        self.bridge().step().await.map_err(|n| results::error_from_engine(&n))
    }

    async fn call_procedure(&mut self, tokens: &[Token], more: bool, rows_mode: Rows) -> io::Result<bool> {
        use super::routine::ParamMode;
        let mut at = 1;
        if tokens.get(at + 1).is_some_and(|t| t.is_op(".")) {
            at += 2;
        }
        let name = tokens
            .get(at)
            .and_then(|t| t.ident())
            .unwrap_or("")
            .to_lowercase();
        let args: Vec<Vec<Token>> = match tokens.get(at + 1) {
            Some(t) if t.is_op("(") => {
                let close =
                    crate::sqlcompat::matching_paren(tokens, at + 1).unwrap_or(tokens.len() - 1);
                crate::sqlcompat::split_commas(&tokens[at + 2..close])
                    .into_iter()
                    .filter(|a| !a.is_empty())
                    .collect()
            }
            _ => Vec::new(),
        };
        let db = self.database_name().to_string();
        let prepared: Result<(String, super::routine::ProcDef, Vec<super::routine::S>), MyError> =
            async {
                let text = self.procedure_definition(&name).await?.ok_or_else(|| {
                    MyError::new(
                        1305,
                        "42000",
                        format!("PROCEDURE {db}.{name} does not exist"),
                    )
                })?;
                self.may_run_procedure(&name).await?;
                let mode = self.mode();
                let (def, body) = self.reading(text.len(), || {
                    let toks = lex::lex(text.as_bytes(), mode).map_err(|e| MyError::syntax(e.0))?;
                    let def = super::routine::parse_create(&toks)
                        .ok_or_else(|| MyError::syntax("a stored definition is not a procedure"))??;
                    let body = super::routine::parse_body(&def.body)?;
                    Ok((def, body))
                })?;
                Ok((text, def, body))
            }
            .await;
        let (text, def, body) = match prepared {
            Ok(p) => p,
            Err(e) => {
                self.err(&e);
                return Ok(false);
            }
        };
        if args.len() != def.params.len() {
            self.err(&MyError::new(
                1318,
                "42000",
                format!(
                    "Incorrect number of arguments for PROCEDURE {db}.{name}; expected {}, got {}",
                    def.params.len(),
                    args.len()
                ),
            ));
            return Ok(false);
        }
        if self.call_depth >= super::routine::MAX_DEPTH {
            self.err(&MyError::new(
                1456,
                "HY000",
                format!(
                    "Recursive limit {} was exceeded for routine {name}",
                    super::routine::MAX_DEPTH
                ),
            ));
            return Ok(false);
        }
        // Parameters: IN takes the argument's value; OUT and INOUT name the
        // user variable they are returned in.
        let strict = self
            .system_variable("sql_mode")
            .and_then(|v| v.text())
            .is_some_and(|m| ["STRICT_", "TRADITIONAL"].iter().any(|s| m.to_ascii_uppercase().contains(s)));
        let mut scope = ProcScope::default();
        let mut outs = Vec::new();
        for (k, (p, arg)) in def.params.iter().zip(&args).enumerate() {
            let out_var = match (p.mode, arg.as_slice()) {
                (ParamMode::In, _) => None,
                (_, [t]) => match &t.tok {
                    Tok::UserVar(v) => Some(v.clone()),
                    _ => None,
                },
                _ => None,
            };
            if p.mode != ParamMode::In && out_var.is_none() {
                self.err(&MyError::new(
                    1414,
                    "42000",
                    format!("OUT or INOUT argument {} for routine {db}.{name} is not a variable or NEW pseudo-variable in BEFORE trigger", k + 1),
                ));
                return Ok(false);
            }
            let value = if p.mode == ParamMode::Out {
                Value::Null
            } else {
                match self.evaluate(arg).await {
                    Ok(v) => v.unwrap_or(Value::Null),
                    Err(e) => {
                        self.err(&e);
                        return Ok(false);
                    }
                }
            };
            let value = match p.ty.keep(&p.name, value, strict) {
                Ok(v) => v,
                Err(e) => {
                    self.err(&e);
                    return Ok(false);
                }
            };
            scope.types.insert(p.name.clone(), p.ty);
            scope.vars.insert(p.name.clone(), value);
            if let Some(v) = out_var {
                outs.push((p.name.clone(), v));
            }
        }
        let mut ctx = ProcCtx {
            text: text.into_bytes(),
            scopes: vec![scope],
            rows: rows_mode,
            strict,
            handling: None,
            passed: Vec::new(),
        };
        self.call_depth += 1;
        let r = self.run_list(&mut ctx, &body).await;
        self.call_depth -= 1;
        match r? {
            Ctl::Fail(e) => {
                self.err(&e);
                return Ok(false);
            }
            Ctl::Sent => return Ok(false),
            _ => {}
        }
        for (param, var) in outs {
            let v = ctx.scopes[0]
                .vars
                .get(&param)
                .cloned()
                .unwrap_or(Value::Null);
            if let Err(e) = self.keep_user_var(var, v) {
                self.err(&e);
                return Ok(false);
            }
        }
        self.ok_more(more);
        Ok(true)
    }

    fn var_value(ctx: &ProcCtx, name: &str) -> Option<Value> {
        ctx.scopes
            .iter()
            .rev()
            .find_map(|s| s.vars.get(name).cloned())
    }

    /// Sets the local variable `name`, in the form it is declared; `false`
    /// when there is none.
    fn set_var(ctx: &mut ProcCtx, name: &str, value: Value) -> Result<bool, MyError> {
        let strict = ctx.strict;
        match ctx
            .scopes
            .iter_mut()
            .rev()
            .find(|s| s.vars.contains_key(name))
        {
            Some(s) => {
                let value = match s.types.get(name) {
                    Some(ty) => ty.keep(name, value, strict)?,
                    None => value,
                };
                s.vars.insert(name.to_string(), value);
                Ok(true)
            }
            None => Ok(false),
        }
    }

    fn subst(ctx: &ProcCtx, tokens: &[Token]) -> Vec<Token> {
        super::routine::substitute(tokens, &|n| Self::var_value(ctx, n).map(|v| v.token()))
    }

    async fn proc_eval(&mut self, ctx: &ProcCtx, tokens: &[Token]) -> Result<Value, MyError> {
        let t = Self::subst(ctx, tokens);
        Ok(self.evaluate(&t).await?.unwrap_or(Value::Null))
    }

    /// A query of the procedure (SELECT … INTO's, a cursor's), as it is read.
    fn proc_tokens(&self, ctx: &ProcCtx, tokens: &[Token]) -> Vec<Token> {
        self.rename_temp_references(Self::subst(ctx, tokens))
    }

    fn assign_target(
        &mut self,
        ctx: &mut ProcCtx,
        name: &str,
        value: Value,
    ) -> Result<(), MyError> {
        if let Some(user) = name.strip_prefix('@') {
            return self.keep_user_var(user.to_string(), value);
        }
        if Self::set_var(ctx, name, value)? {
            Ok(())
        } else {
            Err(MyError::new(
                1327,
                "42000",
                format!("Undeclared variable: {name}"),
            ))
        }
    }

    /// An error in the body: the innermost handler for it runs, or it ends
    /// the CALL (`fatal`; otherwise it is only a warning, as SELECT … INTO
    /// of no rows is).
    fn raise<'a>(
        &'a mut self,
        ctx: &'a mut ProcCtx,
        error: MyError,
        fatal: bool,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<Ctl>> + Send + 'a>> {
        Box::pin(async move {
            // What stops the CALL is no error a handler takes.
            if let Some(n) = self.bridge().over() {
                return Ok(Ctl::Fail(results::error_from_engine(&n)));
            }
            let found = ctx.scopes.iter().enumerate().rev().find_map(|(d, s)| {
                if ctx.passed.iter().any(|p| p.contains(&d)) {
                    return None;
                }
                s.handlers
                    .iter()
                    .find(|(_, conds, _)| conds.iter().any(|c| c.matches(error.code, error.state)))
                    .map(|(exit, _, body)| (d, *exit, body.clone()))
            });
            let Some((depth, exit, body)) = found else {
                if fatal {
                    return Ok(Ctl::Fail(error));
                }
                // As many as MySQL keeps (max_error_count).
                if self.warnings.len() < 1024 {
                    self.warnings
                        .push(("Warning".into(), error.code, error.message));
                }
                return Ok(Ctl::Next);
            };
            let previous = ctx.handling.replace(error);
            ctx.passed.push(depth..ctx.scopes.len());
            let r = self.run_s(ctx, &body).await?;
            ctx.passed.pop();
            ctx.handling = previous;
            Ok(match r {
                Ctl::Fail(e) => Ctl::Fail(e),
                Ctl::Sent => Ctl::Sent,
                // Its own error left a block further out.
                Ctl::Exit(d) if d < depth => Ctl::Exit(d),
                _ if exit => Ctl::Exit(depth),
                _ => Ctl::Next,
            })
        })
    }

    fn run_list<'a>(
        &'a mut self,
        ctx: &'a mut ProcCtx,
        list: &'a [super::routine::S],
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<Ctl>> + Send + 'a>> {
        Box::pin(async move {
            // Every turn of a loop runs its body here, an empty one too.
            if let Err(e) = self.step().await {
                return Ok(Ctl::Fail(e));
            }
            // Procedures that call each other add up.
            if crate::core::stack_limit::low_for_a_statement() {
                return Ok(Ctl::Fail(super::routine::too_deep()));
            }
            for s in list {
                match self.run_s(ctx, s).await? {
                    Ctl::Next => {}
                    other => return Ok(other),
                }
            }
            Ok(Ctl::Next)
        })
    }

    /// A loop's body once: whether to go on, or how the loop ends.
    fn loop_turn(ctl: Ctl, label: &Option<String>) -> Result<bool, Ctl> {
        match ctl {
            Ctl::Next => Ok(true),
            Ctl::Iterate(l) if label.as_deref() == Some(l.as_str()) => Ok(true),
            Ctl::Leave(l) if label.as_deref() == Some(l.as_str()) => Ok(false),
            other => Err(other),
        }
    }

    fn run_s<'a>(
        &'a mut self,
        ctx: &'a mut ProcCtx,
        s: &'a super::routine::S,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<Ctl>> + Send + 'a>> {
        use super::routine::S;
        Box::pin(async move {
            const MAX_TURNS: u64 = 10_000_000;
            macro_rules! eval {
                ($tokens:expr) => {
                    match self.proc_eval(ctx, $tokens).await {
                        Ok(v) => v,
                        Err(e) => return self.raise(ctx, e, true).await,
                    }
                };
            }
            if let Err(e) = self.step().await {
                return Ok(Ctl::Fail(e));
            }
            match s {
                S::Sql(tokens) => {
                    if let Some(into) = super::routine::select_into(tokens) {
                        let (query, names) = match into {
                            Ok(into) => into,
                            Err(e) => return self.raise(ctx, e, true).await,
                        };
                        let query = self.proc_tokens(ctx, &query);
                        let row = match self.row_for(&ctx.text, query, names.len()).await {
                            Ok(row) => row,
                            Err(e) => return self.raise(ctx, e, true).await,
                        };
                        self.row_count = if row.is_some() { 1 } else { -1 };
                        self.found_rows = u64::from(row.is_some());
                        let Some(row) = row else {
                            return self.raise(ctx, no_data(), false).await;
                        };
                        for (n, v) in names.iter().zip(row) {
                            if let Err(e) = self.assign_target(ctx, n, v) {
                                return self.raise(ctx, e, true).await;
                            }
                        }
                        return Ok(Ctl::Next);
                    }
                    let t = Self::subst(ctx, tokens);
                    self.inner_statement(ctx, t).await
                }
                S::Block { label, body } => {
                    ctx.scopes.push(ProcScope::default());
                    let depth = ctx.scopes.len() - 1;
                    let r = self.run_list(ctx, body).await;
                    ctx.scopes.pop();
                    Ok(match r? {
                        Ctl::Exit(d) if d == depth => Ctl::Next,
                        Ctl::Leave(l) if label.as_deref() == Some(l.as_str()) => Ctl::Next,
                        other => other,
                    })
                }
                S::Declare { names, ty, default } => {
                    let v = match default {
                        Some(d) => eval!(d),
                        None => Value::Null,
                    };
                    let name = names.first().map_or("", String::as_str);
                    let v = match ty.keep(name, v, ctx.strict) {
                        Ok(v) => v,
                        Err(e) => return self.raise(ctx, e, true).await,
                    };
                    let scope = ctx.scopes.last_mut().expect("a scope");
                    for n in names {
                        scope.types.insert(n.clone(), *ty);
                        scope.vars.insert(n.clone(), v.clone());
                    }
                    Ok(Ctl::Next)
                }
                S::Cursor { name, select } => {
                    ctx.scopes
                        .last_mut()
                        .expect("a scope")
                        .cursors
                        .insert(name.clone(), (select.clone(), None));
                    Ok(Ctl::Next)
                }
                S::Handler {
                    exit,
                    conditions,
                    body,
                } => {
                    ctx.scopes.last_mut().expect("a scope").handlers.push((
                        *exit,
                        conditions.clone(),
                        (**body).clone(),
                    ));
                    Ok(Ctl::Next)
                }
                S::Set(assignments) => {
                    for (target, expr) in assignments {
                        let local = match target.as_slice() {
                            [t] => t
                                .ident()
                                .map(str::to_lowercase)
                                .filter(|n| Self::var_value(ctx, n).is_some()),
                            _ => None,
                        };
                        match local {
                            Some(n) => {
                                let v = eval!(expr);
                                if let Err(e) = Self::set_var(ctx, &n, v) {
                                    return self.raise(ctx, e, true).await;
                                }
                            }
                            None => {
                                let mut t = vec![Token::word("SET")];
                                t.extend(target.iter().cloned());
                                t.push(Token::op("="));
                                t.extend(Self::subst(ctx, expr));
                                match self.inner_statement(ctx, t).await? {
                                    Ctl::Next => {}
                                    other => return Ok(other),
                                }
                            }
                        }
                    }
                    Ok(Ctl::Next)
                }
                S::If {
                    branches,
                    otherwise,
                } => {
                    for (cond, body) in branches {
                        let v = eval!(cond);
                        if truthy(&v) {
                            return self.run_list(ctx, body).await;
                        }
                    }
                    match otherwise {
                        Some(body) => self.run_list(ctx, body).await,
                        None => Ok(Ctl::Next),
                    }
                }
                S::Case {
                    operand,
                    whens,
                    otherwise,
                } => {
                    for (when, body) in whens {
                        let cond = match operand {
                            Some(o) => {
                                let mut c = vec![Token::op("(")];
                                c.extend(o.iter().cloned());
                                c.extend([Token::op(")"), Token::op("="), Token::op("(")]);
                                c.extend(when.iter().cloned());
                                c.push(Token::op(")"));
                                c
                            }
                            None => when.clone(),
                        };
                        let v = eval!(&cond);
                        if truthy(&v) {
                            return self.run_list(ctx, body).await;
                        }
                    }
                    match otherwise {
                        Some(body) => self.run_list(ctx, body).await,
                        None => {
                            self.raise(
                                ctx,
                                MyError::new(1339, "20000", "Case not found for CASE statement"),
                                true,
                            )
                            .await
                        }
                    }
                }
                S::While {
                    label,
                    condition,
                    body,
                } => {
                    for _ in 0..MAX_TURNS {
                        let v = eval!(condition);
                        if !truthy(&v) {
                            return Ok(Ctl::Next);
                        }
                        let r = self.run_list(ctx, body).await?;
                        match Self::loop_turn(r, label) {
                            Ok(true) => {}
                            Ok(false) => return Ok(Ctl::Next),
                            Err(other) => return Ok(other),
                        }
                    }
                    Ok(Ctl::Fail(MyError::new(
                        50000,
                        "HY000",
                        "a loop ran more than ten million times; stopped",
                    )))
                }
                S::Repeat { label, body, until } => {
                    for _ in 0..MAX_TURNS {
                        let r = self.run_list(ctx, body).await?;
                        match Self::loop_turn(r, label) {
                            Ok(true) => {}
                            Ok(false) => return Ok(Ctl::Next),
                            Err(other) => return Ok(other),
                        }
                        let v = eval!(until);
                        if truthy(&v) {
                            return Ok(Ctl::Next);
                        }
                    }
                    Ok(Ctl::Fail(MyError::new(
                        50000,
                        "HY000",
                        "a loop ran more than ten million times; stopped",
                    )))
                }
                S::Loop { label, body } => {
                    for _ in 0..MAX_TURNS {
                        let r = self.run_list(ctx, body).await?;
                        match Self::loop_turn(r, label) {
                            Ok(true) => {}
                            Ok(false) => return Ok(Ctl::Next),
                            Err(other) => return Ok(other),
                        }
                    }
                    Ok(Ctl::Fail(MyError::new(
                        50000,
                        "HY000",
                        "a loop ran more than ten million times; stopped",
                    )))
                }
                S::Leave(l) => Ok(Ctl::Leave(l.clone())),
                S::Iterate(l) => Ok(Ctl::Iterate(l.clone())),
                S::Open(name) => {
                    let Some(d) = ctx
                        .scopes
                        .iter()
                        .rposition(|s| s.cursors.contains_key(name))
                    else {
                        return self
                            .raise(
                                ctx,
                                MyError::new(1324, "42000", format!("Undefined CURSOR: {name}")),
                                true,
                            )
                            .await;
                    };
                    let (select, open) = ctx.scopes[d].cursors[name].clone();
                    if open.is_some() {
                        return self
                            .raise(
                                ctx,
                                MyError::new(1325, "24000", "Cursor is already open"),
                                true,
                            )
                            .await;
                    }
                    let query = self.proc_tokens(ctx, &select);
                    let rows = match self.query_values(&ctx.text, query).await {
                        Ok((_, rows)) => rows,
                        Err(e) => return self.raise(ctx, e, true).await,
                    };
                    ctx.scopes[d]
                        .cursors
                        .insert(name.clone(), (select, Some(rows.into_iter().collect())));
                    Ok(Ctl::Next)
                }
                S::Fetch { cursor, into } => {
                    let Some(d) = ctx
                        .scopes
                        .iter()
                        .rposition(|s| s.cursors.contains_key(cursor))
                    else {
                        return self
                            .raise(
                                ctx,
                                MyError::new(1324, "42000", format!("Undefined CURSOR: {cursor}")),
                                true,
                            )
                            .await;
                    };
                    let row = match ctx.scopes[d]
                        .cursors
                        .get_mut(cursor)
                        .and_then(|c| c.1.as_mut())
                    {
                        None => {
                            return self
                                .raise(ctx, MyError::new(1326, "24000", "Cursor is not open"), true)
                                .await;
                        }
                        Some(rows) => rows.pop_front(),
                    };
                    let Some(row) = row else {
                        return self.raise(ctx, no_data(), true).await;
                    };
                    if row.len() != into.len() {
                        return self
                            .raise(
                                ctx,
                                MyError::new(1328, "HY000", "Incorrect number of FETCH variables"),
                                true,
                            )
                            .await;
                    }
                    for (n, v) in into.iter().zip(row) {
                        if let Err(e) = self.assign_target(ctx, n, v) {
                            return self.raise(ctx, e, true).await;
                        }
                    }
                    Ok(Ctl::Next)
                }
                S::Close(name) => {
                    let Some(d) = ctx
                        .scopes
                        .iter()
                        .rposition(|s| s.cursors.contains_key(name))
                    else {
                        return self
                            .raise(
                                ctx,
                                MyError::new(1324, "42000", format!("Undefined CURSOR: {name}")),
                                true,
                            )
                            .await;
                    };
                    let open = ctx.scopes[d].cursors.get_mut(name).map(|c| c.1.take());
                    if !matches!(open, Some(Some(_))) {
                        return self
                            .raise(ctx, MyError::new(1326, "24000", "Cursor is not open"), true)
                            .await;
                    }
                    Ok(Ctl::Next)
                }
                S::Signal {
                    state,
                    message,
                    code,
                } => {
                    let text = match message {
                        Some(m) => eval!(m).text().unwrap_or_default(),
                        None => "Unhandled user-defined exception condition".to_string(),
                    };
                    let error = MyError::new(
                        code.unwrap_or(if state.starts_with("45") { 1644 } else { 1644 }),
                        static_state(state),
                        text,
                    );
                    self.raise(ctx, error, !state.starts_with("01")).await
                }
                S::Resignal => match ctx.handling.clone() {
                    Some(e) => Ok(Ctl::Fail(e)),
                    None => Ok(Ctl::Fail(MyError::new(
                        1645,
                        "0K000",
                        "RESIGNAL when handler not active",
                    ))),
                },
            }
        })
    }

    /// A statement of the body through the session, answering only with a
    /// result set: an OK is taken back, an error goes to the handlers.
    async fn inner_statement(&mut self, ctx: &mut ProcCtx, tokens: Vec<Token>) -> io::Result<Ctl> {
        // A loop of result sets with no row in them adds up too.
        if self.io.pending() > 64 * 1024 {
            self.limit_writes();
            self.io.flush().await?;
        }
        let mark = self.io.mark();
        let text = ctx.text.clone();
        let ok = self.statement(&text, tokens, true, ctx.rows).await?;
        if ok {
            if self.io.first_since(mark) == Some(0x00) {
                self.io.rewind(mark);
            }
            return Ok(Ctl::Next);
        }
        let error = self
            .last_error
            .clone()
            .unwrap_or_else(|| MyError::new(1105, "HY000", "a statement in the procedure failed"));
        if !self.io.rewind(mark) {
            return Ok(Ctl::Sent);
        }
        self.raise(ctx, error, true).await
    }
}

/// A statement with its TEMPORARY tables named as the tables holding them.
struct TempBound {
    tokens: Vec<Token>,
    /// CREATE TEMPORARY TABLE: (its name, the table made).
    created: Option<(String, String)>,
    /// DROP TABLE of temporary tables: their names.
    dropped: Vec<String>,
    /// DROP TEMPORARY TABLE IF EXISTS of none: answered OK, nothing runs.
    noop: bool,
}

/// Each of `held`'s names, where a table's name stands in the statement, as
/// the table it is held in. `database.name` is the same table, as in MySQL:
/// left as it was, a write went to the stored table of that name.
fn rename_held(tokens: Vec<Token>, held: &HashMap<String, String>, database: &str) -> Vec<Token> {
    use crate::sqlcompat::kw;
    // Their target stands without a word before it: `INSERT t`, `REPLACE t`,
    // `TRUNCATE t`, `DELETE t FROM t JOIN u`. As the first word alone:
    // `REPLACE(a, b, c)` and `INSERT(…)` are functions too.
    let mut in_tables = ["INSERT", "REPLACE", "TRUNCATE", "DELETE"].iter().any(|w| kw(&tokens, 0, w));
    let mut out = Vec::with_capacity(tokens.len());
    for k in 0..tokens.len() {
        let t = &tokens[k];
        let word = match &t.tok {
            Tok::Word(w) => Some(w.to_ascii_uppercase()),
            _ => None,
        };
        let table = t.ident().and_then(|n| held.get(&n.to_lowercase()));
        let prev_dot = k > 0 && tokens[k - 1].is_op(".");
        let next_dot = tokens.get(k + 1).is_some_and(|n| n.is_op("."));
        let next_call = tokens.get(k + 1).is_some_and(|n| n.is_op("("));
        // Named by this database: `db.t`, not the `t` of `x.db.t`.
        let qualified = prev_dot
            && k >= 2
            && tokens[k - 2].ident().is_some_and(|d| d.eq_ignore_ascii_case(database))
            && !(k >= 3 && tokens[k - 3].is_op("."));
        let start = if qualified { k - 2 } else { k };
        let before = |words: &[&str]| start > 0 && words.iter().any(|w| kw(&tokens, start - 1, w));
        // `INSERT INTO t (a, b)`: the parenthesis opens the columns, and is
        // no call's.
        let columns = next_call
            && before(&["INTO", "INSERT", "REPLACE", "IGNORE", "LOW_PRIORITY", "DELAYED", "HIGH_PRIORITY"]);
        // `CREATE TABLE t LIKE u`: a stored table, made beside the temporary
        // one.
        let made = kw(&tokens, 0, "CREATE") && before(&["TABLE", "EXISTS"]);
        match (table, word.as_deref()) {
            (Some(table), _)
                if (!prev_dot || qualified) && (!next_call || columns) && !made && (in_tables || next_dot) =>
            {
                out.push(Token {
                    tok: Tok::Quoted(table.clone()),
                    space: t.space,
                    span: t.span,
                    national: false,
                });
                continue;
            }
            // `ON DUPLICATE KEY UPDATE v = 1`: columns follow, not a table.
            (_, Some("UPDATE")) if k > 0 && kw(&tokens, k - 1, "KEY") => in_tables = false,
            (
                _,
                Some(
                    "FROM" | "JOIN" | "INTO" | "UPDATE" | "TABLE" | "TABLES" | "DESCRIBE"
                    | "DESC" | "EXPLAIN",
                ),
            ) => in_tables = true,
            (
                _,
                Some(
                    "WHERE" | "ON" | "SET" | "GROUP" | "ORDER" | "LIMIT" | "USING" | "VALUES"
                    | "VALUE" | "SELECT" | "HAVING" | "UNION" | "LIKE" | "WITH",
                ),
            ) => in_tables = false,
            _ => {}
        }
        if t.is_op("(") {
            in_tables = false;
        }
        out.push(t.clone());
    }
    out
}

/// TEMPORARY tables, which the engine does not have: a table per
/// connection, under a name of its own, dropped when the connection ends
/// or is reset. A temporary table hides a table of its name, as in MySQL.
impl Session {
    fn temp_name(&self, name: &str) -> String {
        format!("{}{}", self.temp_prefix, name.to_lowercase())
    }

    fn bind_temp_tables(&self, tokens: Vec<Token>) -> Result<TempBound, MyError> {
        use crate::sqlcompat::kw;
        let quoted = |t: &Token, name: String| Token {
            tok: Tok::Quoted(name),
            space: t.space,
            span: t.span,
            national: false,
        };
        // CREATE TEMPORARY TABLE [IF NOT EXISTS] name …
        if kw(&tokens, 0, "CREATE") && kw(&tokens, 1, "TEMPORARY") && kw(&tokens, 2, "TABLE") {
            let mut at = 3;
            if kw(&tokens, at, "IF") && kw(&tokens, at + 1, "NOT") && kw(&tokens, at + 2, "EXISTS")
            {
                at += 3;
            }
            let mut name_at = at;
            if tokens.get(at + 1).is_some_and(|t| t.is_op(".")) {
                name_at = at + 2;
            }
            let name = tokens
                .get(name_at)
                .and_then(|t| t.ident())
                .ok_or_else(|| MyError::syntax("CREATE TEMPORARY TABLE needs a name"))?
                .to_lowercase();
            let table = self.temp_name(&name);
            let mut out: Vec<Token> = Vec::with_capacity(tokens.len());
            for (k, t) in tokens.iter().enumerate() {
                if k == 1 {
                    continue;
                }
                if k == at && name_at != at {
                    continue;
                }
                if k == at + 1 && name_at != at {
                    continue;
                }
                out.push(if k == name_at {
                    quoted(t, table.clone())
                } else {
                    t.clone()
                });
            }
            return Ok(TempBound {
                tokens: out,
                created: Some((name, table)),
                dropped: Vec::new(),
                noop: false,
            });
        }
        // DROP [TEMPORARY] TABLE [IF EXISTS] a, b
        let mut dropped = Vec::new();
        if kw(&tokens, 0, "DROP")
            && (kw(&tokens, 1, "TABLE") || (kw(&tokens, 1, "TEMPORARY") && kw(&tokens, 2, "TABLE")))
        {
            let temporary = kw(&tokens, 1, "TEMPORARY");
            let mut at = if temporary { 3 } else { 2 };
            let if_exists = kw(&tokens, at, "IF") && kw(&tokens, at + 1, "EXISTS");
            if if_exists {
                at += 2;
            }
            for part in crate::sqlcompat::split_commas(&tokens[at..]) {
                let name = part
                    .last()
                    .and_then(|t| t.ident())
                    .unwrap_or("")
                    .to_lowercase();
                if self.temp_tables.contains_key(&name) {
                    dropped.push(name);
                } else if temporary && !if_exists {
                    return Err(MyError::new(
                        1051,
                        "42S02",
                        format!("Unknown table '{name}'"),
                    ));
                }
            }
            if temporary {
                // Only the temporary tables named.
                if dropped.is_empty() {
                    return Ok(TempBound {
                        tokens,
                        created: None,
                        dropped,
                        noop: true,
                    });
                }
                let mut out = vec![tokens[0].clone(), tokens[2].clone()];
                for (n, name) in dropped.iter().enumerate() {
                    if n > 0 {
                        out.push(Token::op(","));
                    }
                    out.push(Token::new(Tok::Quoted(self.temp_tables[name].clone())));
                }
                return Ok(TempBound {
                    tokens: out,
                    created: None,
                    dropped,
                    noop: false,
                });
            }
        }
        Ok(TempBound {
            tokens: self.rename_temp_references(tokens),
            created: None,
            dropped,
            noop: false,
        })
    }

    /// Each temporary table's name, where a table's name stands, as the
    /// table holding it.
    fn rename_temp_references(&self, tokens: Vec<Token>) -> Vec<Token> {
        if self.temp_tables.is_empty() {
            return tokens;
        }
        rename_held(tokens, &self.temp_tables, self.database_name())
    }

    /// Drops the connection's temporary tables. One that another session holds
    /// is dropped later, and its name is not one of this connection's any
    /// more.
    async fn drop_temp_tables(&mut self) {
        self.temp_tables.clear();
        if self.made.is_empty() {
            return;
        }
        let mut made = std::mem::take(&mut self.made);
        made.drop_on(self.bridge()).await;
        if !made.is_empty() {
            drop(self.later().drop_all(made));
            self.temp_prefix = crate::sqlcompat::temp_table_prefix("my", crate::sqlcompat::next_connection_id());
        }
    }

    /// After a `USE`: the temporary tables are those made in the database
    /// that is open now, as in MySQL.
    fn temp_tables_here(&mut self) {
        self.temp_tables.clear();
        let Some(bridge) = &self.bridge else { return };
        self.made.prune(bridge);
        for table in self.made.of(&bridge.database_name) {
            if let Some(name) = table.strip_prefix(&self.temp_prefix) {
                self.temp_tables.insert(name.to_string(), table.clone());
            }
        }
    }

    fn later(&self) -> Later {
        Later {
            catalog: self.shared.catalog.clone(),
            login: self.login.clone(),
            limits: self.shared.config.limits,
            port: Some("mysql"),
            stopping: self.shared.stopping.subscribe(),
        }
    }
}

/// A parameter's value, for the engine.
enum ParamValue {
    Text(String),
    /// A value bound with a numeric type (TINY … LONGLONG, FLOAT, DOUBLE):
    /// inlined as a number. As a string, `NULLIF(?, id)` compared text with
    /// an integer and the statement failed; `col > ?` compared as text.
    Num(String),
    Bytes(Vec<u8>),
}

fn decode_params(
    r: &mut Reader<'_>,
    prepared: &mut Prepared,
) -> Result<Vec<Option<ParamValue>>, MyError> {
    let bad = |_| MyError::new(1210, "HY000", "Incorrect arguments to mysqld_stmt_execute");
    let n = prepared.params;
    let _flags = r.u8().map_err(bad)?;
    let _iterations = r.u32().map_err(bad)?;
    if n == 0 {
        return Ok(Vec::new());
    }
    let bitmap = r.bytes(n.div_ceil(8)).map_err(bad)?.to_vec();
    let bound = r.u8().map_err(bad)?;
    if bound == 1 {
        let mut types = Vec::with_capacity(n);
        for _ in 0..n {
            let t = r.u8().map_err(bad)?;
            let flags = r.u8().map_err(bad)?;
            types.push((t, flags & 0x80 != 0));
        }
        prepared.param_types = types;
    }
    if prepared.param_types.len() != n {
        return Err(MyError::new(
            1210,
            "HY000",
            "Incorrect arguments to mysqld_stmt_execute: no parameter types were bound",
        ));
    }
    let mut out = Vec::with_capacity(n);
    for k in 0..n {
        if bitmap[k / 8] & (1 << (k % 8)) != 0 {
            out.push(None);
            continue;
        }
        if let Some(data) = u16::try_from(k).ok().and_then(|k| prepared.long_data.get(&k)) {
            out.push(Some(ParamValue::Bytes(data.clone())));
            continue;
        }
        let (t, unsigned) = prepared.param_types[k];
        use results::*;
        let v = match t {
            T_TINY => {
                let b = r.u8().map_err(bad)?;
                ParamValue::Num(if unsigned {
                    b.to_string()
                } else {
                    (b as i8).to_string()
                })
            }
            T_SHORT | T_YEAR => {
                let v = r.u16().map_err(bad)?;
                ParamValue::Num(if unsigned {
                    v.to_string()
                } else {
                    (v as i16).to_string()
                })
            }
            T_LONG | T_INT24 => {
                let v = r.u32().map_err(bad)?;
                ParamValue::Num(if unsigned {
                    v.to_string()
                } else {
                    (v as i32).to_string()
                })
            }
            T_LONGLONG => {
                let v = r.u64().map_err(bad)?;
                ParamValue::Num(if unsigned {
                    v.to_string()
                } else {
                    (v as i64).to_string()
                })
            }
            T_FLOAT => ParamValue::Num(
                f32::from_le_bytes(r.bytes(4).map_err(bad)?.try_into().unwrap()).to_string(),
            ),
            T_DOUBLE => ParamValue::Num(
                f64::from_le_bytes(r.bytes(8).map_err(bad)?.try_into().unwrap()).to_string(),
            ),
            T_DATE | T_DATETIME | T_TIMESTAMP => {
                let len = r.u8().map_err(bad)?;
                let b = r.bytes(len as usize).map_err(bad)?;
                let get = |i: usize| b.get(i).copied().unwrap_or(0);
                let year = if b.len() >= 2 {
                    u16::from_le_bytes([b[0], b[1]])
                } else {
                    0
                };
                let micros = if b.len() >= 11 {
                    u32::from_le_bytes([b[7], b[8], b[9], b[10]])
                } else {
                    0
                };
                let date = format!("{year:04}-{:02}-{:02}", get(2), get(3));
                ParamValue::Text(if t == T_DATE {
                    date
                } else if micros > 0 {
                    format!(
                        "{date} {:02}:{:02}:{:02}.{micros:06}",
                        get(4),
                        get(5),
                        get(6)
                    )
                } else {
                    format!("{date} {:02}:{:02}:{:02}", get(4), get(5), get(6))
                })
            }
            T_TIME => {
                let len = r.u8().map_err(bad)?;
                let b = r.bytes(len as usize).map_err(bad)?;
                if b.is_empty() {
                    ParamValue::Text("00:00:00".into())
                } else if b.len() != 8 && b.len() != 12 {
                    return Err(MyError::new(1210, "HY000", "Incorrect arguments to mysqld_stmt_execute"));
                } else {
                    let negative = b[0] == 1;
                    let days = u32::from_le_bytes([b[1], b[2], b[3], b[4]]);
                    let micros = if b.len() >= 12 {
                        u32::from_le_bytes([b[8], b[9], b[10], b[11]])
                    } else {
                        0
                    };
                    let hours = days as u64 * 24 + b[5] as u64;
                    let mut text = format!(
                        "{}{hours:02}:{:02}:{:02}",
                        if negative { "-" } else { "" },
                        b[6],
                        b[7]
                    );
                    if micros > 0 {
                        text.push_str(&format!(".{micros:06}"));
                    }
                    ParamValue::Text(text)
                }
            }
            T_NULL => {
                out.push(None);
                continue;
            }
            _ => {
                let bytes = r.lenenc_str().map_err(bad)?.to_vec();
                match String::from_utf8(bytes) {
                    Ok(text)
                        if !matches!(t, T_BLOB | T_TINY_BLOB | T_MEDIUM_BLOB | T_LONG_BLOB) =>
                    {
                        ParamValue::Text(text)
                    }
                    Ok(text) => ParamValue::Bytes(text.into_bytes()),
                    Err(e) => ParamValue::Bytes(e.into_bytes()),
                }
            }
        };
        // A zero date bound as a value: the engine's stand-in for it.
        let v = match v {
            ParamValue::Text(t) => match translate::zero_date_stand_in(t.as_bytes()) {
                Some(stand_in) => ParamValue::Text(stand_in.to_string()),
                None => ParamValue::Text(t),
            },
            other => other,
        };
        out.push(Some(v));
    }
    Ok(out)
}

/// A `?` that is a column of the table a query makes, with the type it was
/// bound with; `None` leaves it to its value (a string, an unsigned number
/// past `bigint`, a NULL bound with no type or as a decimal, whose scale is
/// not known). As a literal a date or a NULL made a text column.
fn made_column(
    t: &Token,
    given: crate::sqlcompat::Given,
    types: &[(u8, bool)],
    values: &[Option<ParamValue>],
) -> Option<Vec<Token>> {
    use crate::sqlcompat::Given;
    use results::*;
    let Tok::Param(k) = t.tok else { return None };
    let ty = match (types.get(k)?.0, values.get(k)?) {
        // `IFNULL(?, name)`: the others say the type of a NULL.
        (_, None) if given == Given::Part => return None,
        (T_TINY | T_SHORT | T_LONG | T_INT24 | T_LONGLONG | T_YEAR, None) => "SIGNED",
        (T_TINY | T_SHORT | T_LONG | T_INT24 | T_LONGLONG | T_YEAR, Some(ParamValue::Num(n))) if n.parse::<i64>().is_ok() => "SIGNED",
        (T_FLOAT, _) => "FLOAT",
        (T_DOUBLE, _) => "DOUBLE",
        (T_DECIMAL | T_NEWDECIMAL, Some(ParamValue::Text(n))) if crate::pg_params::is_numeric_literal(n) => {
            return Some(vec![Token::new(num_token(n.trim()))]);
        }
        // What an operator means of these is read from the value, and beside
        // a column (`IFNULL(name, ?)`) they are of the column's type.
        _ if given != Given::Column => return None,
        (T_DATE, _) => "DATE",
        (T_DATETIME | T_TIMESTAMP, _) => "DATETIME",
        (T_TIME, _) => "TIME",
        (T_TINY_BLOB | T_BLOB | T_MEDIUM_BLOB | T_LONG_BLOB, None) => "BINARY",
        (T_TINY_BLOB | T_BLOB | T_MEDIUM_BLOB | T_LONG_BLOB, Some(ParamValue::Bytes(b))) => {
            return Some(vec![Token::new(Tok::Hex(b.clone()))]);
        }
        _ => return None,
    };
    let mut open = Token::op("(");
    open.space = false;
    Some(vec![Token::word("CAST"), open, t.clone(), Token::word("AS"), Token::word(ty), Token::op(")")])
}

/// A numeric parameter as a token: a negative one in parentheses, so
/// `a - ?` does not become `a - -2`, which reads as a comment.
fn num_token(n: &str) -> Tok {
    if n.starts_with('-') { Tok::Raw(format!("({n})")) } else { Tok::Num(n.to_string()) }
}

/// A column as SHOW COLUMNS describes it.
struct Described {
    name: String,
    mysql_type: String,
    /// A text column (has a collation).
    text: bool,
    /// Its collation's MySQL name.
    collation: &'static str,
    nullable: bool,
    key: String,
    /// The engine's default expression.
    expression: Option<String>,
    /// The default as a listing shows it.
    default: Option<String>,
    /// The default as SHOW CREATE TABLE writes it after `DEFAULT`; `None`
    /// when there is none, or MySQL has no words for it.
    default_sql: Option<String>,
    extra: String,
    /// The clock an ON UPDATE sets.
    on_update: Option<String>,
    comment: String,
    auto: bool,
}

/// The MySQL spelling of an engine type.
fn mysql_type_name(
    data_type: &str,
    length: Option<String>,
    precision: Option<String>,
    scale: Option<String>,
    fraction: Option<String>,
) -> (String, bool) {
    let clock = |name: &str| match fraction.as_deref().and_then(|f| f.parse::<u8>().ok()) {
        Some(0) => name.to_string(),
        Some(p @ 1..=6) => format!("{name}({p})"),
        _ => format!("{name}(6)"),
    };
    match data_type {
        "smallint" => ("smallint".into(), false),
        "integer" => ("int".into(), false),
        "bigint" => ("bigint".into(), false),
        "boolean" => ("tinyint(1)".into(), false),
        "real" => ("float".into(), false),
        "double precision" => ("double".into(), false),
        "numeric" => (
            match (precision, scale) {
                // MySQL's largest is decimal(65,30).
                (Some(p), Some(s)) => {
                    let p = p.parse::<i64>().unwrap_or(65).clamp(1, 65);
                    let s = s.parse::<i64>().unwrap_or(0).clamp(0, 30).min(p);
                    format!("decimal({p},{s})")
                }
                _ => "decimal(65,30)".into(),
            },
            false,
        ),
        "character varying" | "character" => (
            match length {
                Some(n) => format!("varchar({n})"),
                None => "text".into(),
            },
            true,
        ),
        "text" => ("text".into(), true),
        "date" => ("date".into(), false),
        "timestamp without time zone" => (clock("datetime"), false),
        "timestamp with time zone" => (clock("timestamp"), false),
        "time without time zone" | "time with time zone" => (clock("time"), false),
        "bytea" => ("longblob".into(), false),
        "json" | "jsonb" => ("json".into(), false),
        "uuid" => ("char(36)".into(), true),
        // The engine's own types: the nearest MySQL has, so that what SHOW
        // CREATE TABLE prints is a statement MySQL reads.
        "oid" => ("bigint".into(), false),
        "name" | "interval" => ("varchar(64)".into(), true),
        "inet" | "cidr" => ("varchar(43)".into(), true),
        "macaddr" => ("varchar(23)".into(), true),
        _ => ("text".into(), true),
    }
}

/// Whether a statement is of the ones over prepared statements, which MySQL
/// takes in no `PREPARE`.
fn runs_prepared(tokens: &[Token]) -> bool {
    use crate::sqlcompat::kw;
    ["PREPARE", "EXECUTE", "DEALLOCATE"].iter().any(|w| kw(tokens, 0, w)) || (kw(tokens, 0, "DROP") && kw(tokens, 1, "PREPARE"))
}

fn check_charset(cs: &str) -> Result<(), MyError> {
    match cs.trim_matches('\'').to_ascii_lowercase().as_str() {
        "" | "utf8mb4" | "utf8" | "utf8mb3" | "ascii" | "binary" | "default" => Ok(()),
        other => Err(MyError::new(
            1115,
            "42000",
            format!("Unknown character set: '{other}' (this server speaks utf8mb4 only)"),
        )),
    }
}

fn wrong_value(name: &str, value: &Value) -> MyError {
    MyError::new(
        1231,
        "42000",
        format!(
            "Variable '{name}' can't be set to the value of '{}'",
            value.text().unwrap_or_else(|| "NULL".into())
        ),
    )
}

/// The engine's statement for MySQL's `time_zone`.
fn time_zone_sql(zone: &str) -> String {
    if zone.eq_ignore_ascii_case("SYSTEM") {
        "SET TIME ZONE 'UTC'".to_string()
    } else if let Some(offset) = utc_offset(zone) {
        format!("SET TIME ZONE INTERVAL '{offset}' HOUR TO MINUTE")
    } else {
        format!("SET TIME ZONE '{}'", zone.replace('\'', "''"))
    }
}

/// `+05:30` as `+05:30` for an INTERVAL time zone, or `None` for a named zone.
fn utc_offset(zone: &str) -> Option<String> {
    let z = zone.trim();
    let sign = z.chars().next().filter(|c| *c == '+' || *c == '-')?;
    let (h, m) = z[1..].split_once(':')?;
    let h: u32 = h.parse().ok()?;
    let m: u32 = m.parse().ok()?;
    (h <= 14 && m < 60).then(|| format!("{sign}{h:02}:{m:02}"))
}

/// The insert id an INSERT's OK packet reports.
fn insert_id_of(kind: &Kind, returned: Option<u64>) -> Option<u64> {
    match kind {
        Kind::Insert { auto: Some(_), .. } => returned,
        _ => None,
    }
}

#[cfg(test)]
mod user_var_tests {
    use super::*;

    #[test]
    fn a_sessions_user_variables_have_a_total() {
        let long = || Value::Str("x".repeat(MOST_USER_VARS / 2));
        let mut vars = HashMap::new();
        assert!(!user_vars_full(&vars, "a", &long()));
        vars.insert("a".to_string(), long());
        assert!(user_vars_full(&vars, "b", &long()));
        // One already set may be set again, and to nothing.
        assert!(!user_vars_full(&vars, "a", &long()));
        assert!(!user_vars_full(&vars, "a", &Value::Null));
        assert!(!user_vars_full(&vars, "n", &Value::Int(1)));
    }
}

#[cfg(test)]
mod process_info_tests {
    use super::process_info;

    #[test]
    fn a_password_is_cut_from_the_process_list() {
        for sql in [
            "create user 'b9'@'%' identified by 'SECRETMARK'",
            "ALTER USER b9 IDENTIFIED WITH caching_sha2_password BY 'SECRETMARK'",
            "SET PASSWORD FOR b9 = 'SECRETMARK'",
            "CREATE ROLE b9 LOGIN PASSWORD 'SECRETMARK'",
        ] {
            let shown = process_info("d", sql);
            assert!(!shown.contains("SECRETMARK"), "{shown}");
            assert!(shown.ends_with("<redacted>"), "{shown}");
        }
        assert_eq!(process_info("d", "SELECT 1"), "SELECT 1");
        assert_eq!(process_info("d", &"x".repeat(900)).chars().filter(|c| *c == 'x').count(), 256);
    }
}

#[cfg(test)]
mod columns_scope_tests {
    use super::{columns_scope, ColumnsScope};

    fn scope(sql: &str) -> Option<ColumnsScope> {
        columns_scope(&super::lex::lex(sql.as_bytes(), Default::default()).unwrap())
    }

    fn tables(names: &[&str]) -> Option<ColumnsScope> {
        Some(ColumnsScope::Tables(names.iter().map(|n| n.to_string()).collect()))
    }

    #[test]
    fn a_pinned_table_narrows() {
        // Gitea's (xorm's) per-table read, `||` in its select list and all.
        let gitea = "SELECT `COLUMN_NAME`, (INSTR(VERSION(), 'maria') > 0 && (SUBSTRING_INDEX(VERSION(), '.', 1) > 10 || 1)) AS NEEDS_QUOTE \
                     FROM `INFORMATION_SCHEMA`.`COLUMNS` WHERE `TABLE_SCHEMA` = ? AND `TABLE_NAME` = ? ORDER BY `COLUMNS`.ORDINAL_POSITION ASC";
        assert_eq!(scope(gitea), Some(ColumnsScope::Unbound));
        assert_eq!(
            scope("SELECT column_name FROM information_schema.columns WHERE table_schema = 'db' AND table_name = 'Users'"),
            tables(&["users"])
        );
        assert_eq!(scope("SELECT * FROM information_schema.columns c WHERE 'users' = c.table_name"), tables(&["users"]));
        assert_eq!(
            scope("SELECT * FROM information_schema.columns WHERE table_schema = DATABASE() && table_name = ? ORDER BY ordinal_position"),
            Some(ColumnsScope::Unbound)
        );
    }

    #[test]
    fn anything_unsure_builds_all() {
        let all = Some(ColumnsScope::All);
        assert_eq!(scope("SELECT * FROM users WHERE id = 1"), None);
        assert_eq!(scope("SELECT * FROM information_schema.columns"), all);
        assert_eq!(scope("SELECT * FROM information_schema.columns WHERE table_name = 'a' OR table_name = 'b'"), all);
        assert_eq!(scope("SELECT * FROM information_schema.columns WHERE NOT table_name = 'a'"), all);
        assert_eq!(scope("SELECT * FROM information_schema.columns WHERE table_name IN ('a', 'b')"), all);
        // Not a whole conjunct: true of other tables' rows too.
        for not_a_pin in [
            "(table_name = 'a')",
            "table_name = 'a' = 0",
            "0 = table_name = 'a'",
            "table_name = 'a' IS FALSE",
            "IF(table_name = 'a', 1, 1)",
            "ordinal_position BETWEEN 1 AND table_name = 'a'",
            "CASE WHEN table_name = 'a' THEN 1 ELSE 1 END",
            "table_name = 'a' COLLATE utf8mb4_bin",
        ] {
            assert_eq!(scope(&format!("SELECT * FROM information_schema.columns WHERE {not_a_pin}")), all, "{not_a_pin}");
        }
        assert_eq!(
            scope("SELECT c.column_name FROM information_schema.columns c JOIN information_schema.tables t ON t.table_name = c.table_name WHERE t.table_name = 'a'"),
            all
        );
        assert_eq!(
            scope("SELECT c.column_name FROM information_schema.columns c, information_schema.tables t WHERE t.table_name = 'a'"),
            all
        );
        assert_eq!(
            scope("SELECT * FROM information_schema.columns WHERE table_name = (SELECT 'a')"),
            all
        );
        assert_eq!(
            scope("SELECT column_name FROM information_schema.columns WHERE table_name = 'a' UNION SELECT column_name FROM information_schema.columns"),
            all
        );
    }
}

#[cfg(test)]
mod temporary_name_tests {
    use super::*;

    fn toks(tokens: Vec<Token>) -> Vec<Tok> {
        tokens.into_iter().map(|t| t.tok).collect()
    }

    /// `sql` is read as `expected`, where `acct` is held as `tmp_acct`.
    fn reads(sql: &str, expected: &str) {
        let held = HashMap::from([("acct".to_string(), "tmp_acct".to_string())]);
        let lexed = |sql: &str| lex::lex(sql.as_bytes(), Mode::default()).unwrap();
        assert_eq!(toks(rename_held(lexed(sql), &held, "shop")), toks(lexed(expected)), "{sql}");
    }

    #[test]
    fn a_write_names_the_temporary_table() {
        for (sql, expected) in [
            ("INSERT INTO acct (id, v) VALUES (1, 'a')", "INSERT INTO `tmp_acct` (id, v) VALUES (1, 'a')"),
            ("INSERT INTO `acct`(`v`) SELECT v FROM o", "INSERT INTO `tmp_acct`(`v`) SELECT v FROM o"),
            ("INSERT acct (v) VALUES (1)", "INSERT `tmp_acct` (v) VALUES (1)"),
            ("INSERT IGNORE Acct VALUES (1)", "INSERT IGNORE `tmp_acct` VALUES (1)"),
            ("INSERT INTO acct SET v = 1", "INSERT INTO `tmp_acct` SET v = 1"),
            ("REPLACE INTO acct (id) VALUES (1)", "REPLACE INTO `tmp_acct` (id) VALUES (1)"),
            ("REPLACE LOW_PRIORITY acct(id) VALUES (1)", "REPLACE LOW_PRIORITY `tmp_acct`(id) VALUES (1)"),
            (
                "INSERT INTO acct (id) VALUES (1) ON DUPLICATE KEY UPDATE v = acct.v + 1",
                "INSERT INTO `tmp_acct` (id) VALUES (1) ON DUPLICATE KEY UPDATE v = `tmp_acct`.v + 1",
            ),
            ("INSERT INTO shop.acct (id) VALUES (1)", "INSERT INTO shop.`tmp_acct` (id) VALUES (1)"),
            ("UPDATE `shop`.`acct` SET v = 1", "UPDATE `shop`.`tmp_acct` SET v = 1"),
            ("DELETE FROM shop.acct", "DELETE FROM shop.`tmp_acct`"),
            ("DELETE acct FROM acct JOIN o ON o.id = acct.id", "DELETE `tmp_acct` FROM `tmp_acct` JOIN o ON o.id = `tmp_acct`.id"),
            ("TRUNCATE acct", "TRUNCATE `tmp_acct`"),
            ("DROP TABLE shop.acct", "DROP TABLE shop.`tmp_acct`"),
        ] {
            reads(sql, expected);
        }
    }

    #[test]
    fn what_is_no_temporary_table_keeps_its_name() {
        for sql in [
            "INSERT INTO o (acct) VALUES (1)",
            "INSERT INTO o SET acct = 1",
            "INSERT INTO o (acct) VALUES (1) ON DUPLICATE KEY UPDATE acct = 2",
            "INSERT INTO other.acct (id) VALUES (1)",
            "SELECT acct(1), REPLACE(acct, 'a', 'b') FROM o WHERE acct = 1",
            "SELECT o.acct FROM o",
            "DELETE FROM o WHERE acct = 1",
            "CREATE TABLE acct (id INT)",
            "CREATE TABLE IF NOT EXISTS shop.acct LIKE o",
        ] {
            reads(sql, sql);
        }
    }
}
