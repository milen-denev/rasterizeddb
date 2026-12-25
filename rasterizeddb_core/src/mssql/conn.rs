//! One SQL Server connection: PRELOGIN, TLS, LOGIN7, then requests — SQL
//! batches, RPC calls and transaction-manager requests.
//!
//! **Errors.** In SQL Server an error ends the statement, not the batch or
//! the transaction (unless `XACT_ABORT` is on): the batch goes on with its
//! next statement. Inside a transaction each statement therefore runs under a
//! savepoint, rolled back to if it fails; a deadlock rolls the whole
//! transaction back, as it does there.
//!
//! **Transactions.** `BEGIN TRAN` nests (`@@TRANCOUNT`); only the outermost
//! COMMIT commits, and ROLLBACK ends them all. The client is told when a
//! transaction begins and ends with ENVCHANGE tokens carrying its descriptor,
//! which drivers track.

use std::collections::HashMap;
use std::io;
use std::sync::Arc as StdArc;
use std::sync::atomic::{AtomicU32, Ordering};

use rclite::Arc;
use tokio::io::AsyncWriteExt;

use crate::core::database::Database;
use crate::pgwire::held_wire::HeldWire;
use crate::pgwire::proxied::{
    BridgeOptions, Frame, OpenRefused, PgBridge, PgField, PgNotice, ProxiedLogin, data_row_cells,
    parse_row_description, tag_count,
};
use crate::pgwire::left_tables::{Later, MadeTables, end_session};
use crate::sqlcompat::{Tok, Token, find_top, ident_sql, kw, split_commas};

use super::catalog::{self, Extras};
use super::cursors;
use super::lex;
use super::plan;
use super::routines::{self, ProcDef};
use super::tds::{self, ColType, Column, Message, ParamValue, Reader, TdsStream, Wire};
use super::translate::{self, Env, Forward, Kind, ParamSlot, Stmt, TsqlError, Value};
use super::{MsAuth, MsTls, Shared};

const SERVER_NAME: &str = "rasterizeddb";
const TOO_MANY_CONNECTIONS: &str =
    "Could not connect because the maximum number of user connections has already been reached.";
const STATEMENT_SAVEPOINT: &str = "rdb_tds_statement";
/// How often a write to a CTE that met another session's write is run again
/// inside a transaction (`Session::forward_whole`).
const CTE_WRITE_REPLAYS: usize = 8;

/// The levels a recursive CTE fills with no `MAXRECURSION`: the anchor's and
/// 100 more.
const DEFAULT_LEVELS: u32 = 101;

/// T-SQL's SET options that are accepted and change nothing here. Any name
/// not known at all is error 195 (`Session::set_option`).
const WITHOUT_EFFECT: &[&str] = &[
    "ANSI_DEFAULTS",
    "ANSI_NULLS",
    "ANSI_NULL_DFLT_OFF",
    "ANSI_NULL_DFLT_ON",
    "ANSI_PADDING",
    "ANSI_WARNINGS",
    "ARITHABORT",
    "ARITHIGNORE",
    "CONCAT_NULL_YIELDS_NULL",
    "CURSOR_CLOSE_ON_COMMIT",
    "DATEFORMAT",
    "DEADLOCK_PRIORITY",
    "DISABLE_DEF_CNST_CHK",
    "FIPS_FLAGGER",
    "FORCEPLAN",
    "IDENTITY_INSERT",
    "NO_BROWSETABLE",
    "NUMERIC_ROUNDABORT",
    "OFFSETS",
    "QUERY_GOVERNOR_COST_LIMIT",
    "QUOTED_IDENTIFIER",
    "REMOTE_PROC_TRANSACTIONS",
    "RESULT_SET_CACHING",
    "SHOWPLAN_ALL",
    "SHOWPLAN_TEXT",
    "SHOWPLAN_XML",
    "STATISTICS",
    "TEXTSIZE",
];

/// Whether a batch's errors end it as SQL Server's do (`BatchEnd`), and a
/// batch that writes runs as one unit (`BatchUnit`) so that a compile error
/// can leave it as if nothing ran: SQL Server compiles a batch whole and
/// runs none of it then. Off: every statement commits on its own and the
/// batch goes on after any error. `SET CONFIG mssql.batch_transaction`.
static BATCH_TRANSACTION: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(true);

pub fn batch_transaction() -> bool {
    BATCH_TRANSACTION.load(Ordering::Relaxed)
}

pub fn set_batch_transaction(on: bool) {
    BATCH_TRANSACTION.store(on, Ordering::Relaxed);
}

/// What an error does to the batch it ends in, as SQL Server 2022 does
/// (autocommit, XACT_ABORT off; checked against it statement by statement).
#[derive(Clone, Copy, Debug, PartialEq)]
enum BatchEnd {
    /// Only the statement fails (2627, 547, 8134, ...): the batch goes on.
    Statement,
    /// Raised running the statement (208, a column of a table the batch
    /// itself creates): what ran before stays, nothing after runs; a
    /// client's transaction stays open.
    Stop,
    /// A conversion error (245, 241) or a name taken (2714): as `Stop` in
    /// autocommit, but it rolls
    /// back the client's open transaction whole.
    Doom,
    /// Raised compiling the batch (syntax, 195, a column of a table that
    /// already existed): none of the batch runs, so what ran is undone.
    Compile,
}

/// How error `e`, raised by statement `stmt`, ends its batch. A missing
/// column is a compile error unless the statement names a table the batch
/// creates: SQL Server defers compiling that statement to when it runs (a
/// table the batch only ALTERs is compiled as it was, so not deferred).
fn batch_end(e: &TsqlError, stmt: &Stmt, created: &[String]) -> BatchEnd {
    match e.number {
        102 | 156 | 170 | 191 | 195 | 310 | 402 | 4121 => BatchEnd::Compile,
        207 if !stmt_names_any(stmt, created) => BatchEnd::Compile,
        207 | 208 => BatchEnd::Stop,
        // A `WAITFOR` whose time is none (class 15): a batch with one is
        // never run as a unit, so what it did before stays.
        148 => BatchEnd::Stop,
        // 2714: an object of that name exists (rasterizeddb-ed's b32 against
        // SQL Server 2022: a CREATE TABLE ends the batch and the client's
        // transaction as a conversion error does).
        241 | 245 | 2714 | 8114 => BatchEnd::Doom,
        _ => BatchEnd::Statement,
    }
}

/// The tables a batch creates, lowercased, last name part.
fn tables_made(tokens: &[Token]) -> Vec<String> {
    let mut out = Vec::new();
    for (k, t) in tokens.iter().enumerate() {
        if !t.is_word("TABLE") || !k.checked_sub(1).is_some_and(|p| tokens[p].is_word("CREATE")) {
            continue;
        }
        let mut at = k + 1;
        let mut name = None;
        while let Some(i) = tokens.get(at).and_then(|t| t.ident()) {
            name = Some(i.to_lowercase());
            if !tokens.get(at + 1).is_some_and(|t| t.is_op(".")) {
                break;
            }
            at += 2;
        }
        out.extend(name);
    }
    out
}

/// Whether a statement names any of `names` (lowercased).
fn stmt_names_any(stmt: &Stmt, names: &[String]) -> bool {
    if names.is_empty() {
        return false;
    }
    let tokens = |ts: &[Token]| ts.iter().any(|t| t.ident().is_some_and(|i| names.iter().any(|n| i.eq_ignore_ascii_case(n))));
    match stmt {
        Stmt::Simple(ts) => tokens(ts),
        Stmt::Block(body) => body.iter().any(|s| stmt_names_any(s, names)),
        Stmt::If { condition, then, otherwise } => {
            tokens(condition) || stmt_names_any(then, names) || otherwise.as_ref().is_some_and(|o| stmt_names_any(o, names))
        }
        Stmt::While { condition, body } => tokens(condition) || stmt_names_any(body, names),
        Stmt::Try { body, catch } => body.iter().chain(catch.iter()).any(|s| stmt_names_any(s, names)),
    }
}

/// How a batch is run as one unit, when it is.
#[derive(Clone, Copy, Debug, PartialEq)]
enum BatchUnit {
    /// The batch's own transaction: BEGIN before it, COMMIT after. The
    /// client never sees it (no transaction ENVCHANGE, @@TRANCOUNT 0).
    Transaction,
    /// Inside the client's transaction: a savepoint, `rdb_tds_batch<depth>`.
    Savepoint(u32),
}

const VERSION_TEXT: &str =
    "Microsoft SQL Server 2022 (RTM) - 16.0.4000.0 (X64) \n\tRasterizedDB (SQL Server protocol)";

/// SQL Server's system databases are the default database here: a client
/// connects to `master` to create or drop its own.
fn resolve_database(shared: &Shared, name: &str) -> String {
    if name.is_empty()
        || matches!(
            name.to_ascii_lowercase().as_str(),
            "master" | "model" | "msdb" | "tempdb"
        )
    {
        return shared.catalog.default_name().to_string();
    }
    // SQL Server compares database names without case, and `CREATE DATABASE
    // [DenevColors]` made `denevcolors`: a login naming `DenevColors` must
    // open it.
    if shared.catalog.get(name).is_some() {
        return name.to_string();
    }
    shared
        .catalog
        .names()
        .into_iter()
        .find(|n| n.eq_ignore_ascii_case(name))
        .unwrap_or_else(|| name.to_string())
}

/// What a statement leaves the batch doing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Flow {
    Next,
    Return,
    Break,
    Continue,
    /// XACT_ABORT, or an error that ends the batch.
    Abort,
}

/// A declared variable.
#[derive(Clone, Debug)]
struct Var {
    value: Value,
    string: bool,
    /// Declared varchar/char/text (single-byte), not nvarchar: its bytes
    /// for HASHBYTES and CAST AS varbinary.
    ansi: bool,
    /// The declared type, for converting assigned values.
    numeric: bool,
    /// The type as declared (`translate::type_tokens`).
    declared: StdArc<[Token]>,
}

/// The parameters of an `sp_executesql` (or prepared) statement.
/// The spellings tables and columns were declared with, read from
/// `translate::NAMES_TABLE`: per relation its own (`""`) and each column's,
/// all keyed folded. Read again after this session's DDL, on another
/// database, or after `NAMES_TTL` (another session's DDL).
#[derive(Default)]
struct NameCache {
    database: usize,
    read: Option<std::time::Instant>,
    dirty: bool,
    relations: HashMap<String, HashMap<String, String>>,
    /// A column's spelling over every relation, where they agree (`None`
    /// where two relations spell it differently).
    columns: HashMap<String, Option<String>>,
    /// A constraint's or index's spelling, by the engine's name for it.
    objects: HashMap<String, String>,
    /// The relation each table oid of a RowDescription stands for.
    tables: HashMap<u32, String>,
}

/// A name as the engine keeps it: a space and punctuation in a quoted
/// identifier are stand-ins there (`sql_scan::stored_identifier`), where the
/// recorded names hold the bytes themselves.
fn engine_key(name: &str) -> std::borrow::Cow<'_, str> {
    crate::core::sql_scan::stored_identifier(name)
}

/// The engine type a column of `Forward::ticks` comes in: a COUNT(DISTINCT
/// …)'s bigint, a catalogue view's integer, or the text of a time.
fn tick_carrier(ty: &str) -> u32 {
    match ty {
        "int" => 20,
        "tinyint" | "smallint" => 23,
        _ => 25,
    }
}

/// `at` as `YYYY-MM-DD HH:MM:SS.mmm`, UTC.
fn utc_text(at: std::time::SystemTime) -> String {
    let since = at.duration_since(std::time::UNIX_EPOCH).unwrap_or_default();
    let (days, rest) = (since.as_secs() / 86_400, since.as_secs() % 86_400);
    // The civil date of a day count, in 400-year eras from March.
    let z = days as i64 + 719_468;
    let era = z.div_euclid(146_097);
    let day = z.rem_euclid(146_097);
    let year = (day - day / 1460 + day / 36_524 - day / 146_096) / 365;
    let of_year = day - (365 * year + year / 4 - year / 100);
    let m = (5 * of_year + 2) / 153;
    let month = if m < 10 { m + 3 } else { m - 9 };
    format!(
        "{:04}-{month:02}-{:02} {:02}:{:02}:{:02}.{:03}",
        year + era * 400 + i64::from(month <= 2),
        of_year - (153 * m + 2) / 5 + 1,
        rest / 3600,
        rest / 60 % 60,
        rest % 60,
        since.subsec_millis()
    )
}

/// What a batch over the catalogue needs read (`Session::read_extras`), by
/// the words in its text.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct Wants {
    any: bool,
    views: bool,
    columns: bool,
    roles: bool,
    sessions: bool,
    comments: bool,
    rows: bool,
    sequences: bool,
}

impl Wants {
    /// `lower`: the batch, in lower case. An ordinary batch has none of the
    /// first words and is asked no more.
    fn of(lower: &str) -> Wants {
        let has = |words: &[&str]| words.iter().any(|w| lower.contains(w));
        // A word that begins `prefix`, but for those `not` of the catalogue.
        // One too many costs a read; one missed leaves the catalogue
        // short, so the exceptions are listed and not the readers.
        let word = |prefix: &str, not: &dyn Fn(&str) -> bool| {
            let part = |c: char| c.is_ascii_alphanumeric() || c == '_';
            lower.match_indices(prefix).any(|(at, _)| {
                let rest = &lower[at..];
                let end = rest.find(|c: char| !part(c)).unwrap_or(rest.len());
                !lower[..at].ends_with(part) && !not(&rest[..end])
            })
        };
        // `sys` and the old `sysobjects`; not `SYSDATETIME()` or a column
        // `system_id`.
        let reads = has(&["object_", "information_schema", "col_name", "ident_", "extendedprop", "xp_"])
            || word("sys", &|w: &str| {
                w.contains('_') || matches!(w, "sysdatetime" | "sysutcdatetime" | "sysdatetimeoffset" | "sysname" | "system")
            })
            || word("sp_", &|w: &str| matches!(w, "sp_executesql" | "sp_getapplock" | "sp_releaseapplock"));
        if !reads {
            return Wants::default();
        }
        Wants {
            any: true,
            views: true,
            columns: has(&["columns", "col_name", "sp_help"]),
            roles: has(&["principals", "role_members", "permissions", "sql_logins"]),
            sessions: has(&["dm_exec_", "sysprocesses", "sp_who"]),
            comments: has(&["extended"]),
            rows: has(&["partition", "sysindexes", "sp_spaceused"]),
            sequences: has(&["identity_columns", "ident_"]),
        }
    }
}

/// A name of the engine's as a person reads it: its spaces and dots.
fn plain_name(name: &str) -> String {
    lex::decode_dots(&crate::core::sql_scan::shown_spaces(name)).into_owned()
}

/// `translate::NAMES_TABLE`'s `rel` for databases' names, in the default
/// database.
const DATABASES_REL: &str = "#databases";

const NAMES_TTL: std::time::Duration = std::time::Duration::from_secs(5);

/// How long a read of the recorded names may wait for another session's
/// lock on their table.
const NAMES_WAIT: std::time::Duration = std::time::Duration::from_millis(250);

/// The seconds since midnight `text` names, as `WAITFOR` reads a time:
/// `hh:mm[:ss[.mmm]]`, SQL Server's `hh:mm:ss:mmm`, `AM` or `PM` after it.
/// `dated`: a date may stand before it, and is not read.
fn time_of_day(text: &str, dated: bool) -> Option<f64> {
    let mut text = text.trim();
    if dated && let Some((date, time)) = text.split_once([' ', 'T']) && date.contains('-') {
        text = time.trim();
    }
    let lower = text.to_ascii_lowercase();
    let (clock, half) = match (lower.strip_suffix("am"), lower.strip_suffix("pm")) {
        (Some(t), _) => (t.trim_end(), Some(0)),
        (_, Some(t)) => (t.trim_end(), Some(12)),
        _ => (lower.as_str(), None),
    };
    let number = |digits: &str, most: usize| -> Option<u32> {
        let plain = (1..=most).contains(&digits.len()) && digits.bytes().all(|b| b.is_ascii_digit());
        plain.then(|| digits.parse().ok()).flatten()
    };
    let (clock, fraction) = match clock.split_once('.') {
        Some((c, f)) => (c, number(f, 7)? as f64 / 10f64.powi(f.len() as i32)),
        None => (clock, 0.0),
    };
    let parts: Vec<&str> = clock.split(':').collect();
    let (hours, minutes, seconds, thousandths) = match parts[..] {
        [h, m] if fraction == 0.0 => (h, m, "0", "0"),
        [h, m, s] => (h, m, s, "0"),
        [h, m, s, ms] if fraction == 0.0 => (h, m, s, ms),
        _ => return None,
    };
    let mut hours = number(hours, 2)?;
    if let Some(half) = half {
        if !(1..=12).contains(&hours) {
            return None;
        }
        hours = hours % 12 + half;
    }
    let (minutes, seconds, thousandths) = (number(minutes, 2)?, number(seconds, 2)?, number(thousandths, 3)?);
    (hours < 24 && minutes < 60 && seconds < 60)
        .then(|| (hours * 3600 + minutes * 60 + seconds) as f64 + fraction + thousandths as f64 / 1000.0)
}

/// A line of a definition as `sp_helptext` answers it: in rows of at most
/// 255 UTF-16 units, the width of its column.
fn text_rows(line: &str) -> Vec<String> {
    let (mut rows, mut row, mut units) = (Vec::new(), String::new(), 0);
    for c in line.chars() {
        if units + c.len_utf16() > 255 {
            rows.push(std::mem::take(&mut row));
            units = 0;
        }
        units += c.len_utf16();
        row.push(c);
    }
    rows.push(row);
    rows
}

/// The line of `text` (from 1) that byte `at` is on.
fn line_at(text: &str, at: usize) -> i32 {
    1 + text.as_bytes()[..at.min(text.len())].iter().filter(|b| **b == b'\n').count() as i32
}

impl NameCache {
    /// A result column's name as declared: an all-lower-case name the
    /// engine reports (`SELECT *`, a plain column) shown with the spelling
    /// every relation declared it with; any other name as it is. The
    /// spelling of the column's own table first (`table`, its oid): two
    /// tables may declare `CkCol` and `ckcol`.
    fn column_shown(&self, name: &str, table: u32) -> String {
        if name.bytes().any(|b| b.is_ascii_uppercase()) {
            return name.to_string();
        }
        let key = engine_key(name);
        if let Some(relation) = self.tables.get(&table).and_then(|r| self.relations.get(r))
            && let Some(shown) = relation.get(key.as_ref())
        {
            return shown.clone();
        }
        match self.columns.get(key.as_ref()) {
            Some(Some(shown)) => shown.clone(),
            _ => name.to_string(),
        }
    }

    fn shown(&self, relation: &str, column: &str) -> Option<String> {
        self.relations.get(engine_key(relation).as_ref())?.get(engine_key(column).as_ref()).cloned()
    }

    /// A relation, constraint or column name an engine message quotes, as
    /// declared: its dots real ones (`lex::NAME_DOT`).
    fn table_shown(&self, relation: &str) -> String {
        self.shown(relation, "").unwrap_or_else(|| plain_name(relation))
    }

    fn object_shown(&self, name: &str) -> String {
        self.objects.get(engine_key(name).as_ref()).cloned().unwrap_or_else(|| plain_name(name))
    }

    fn column_of(&self, relation: &str, column: &str) -> String {
        self.shown(relation, column).unwrap_or_else(|| plain_name(column))
    }
}

/// A declared parameter: its name (without @), whether it is a string, the
/// engine type sent for it (0: inferred), and whether it is a number.
/// A parameter: name, string, engine oid, numeric, and single-byte text
/// (`varchar`, as SqlClient's AnsiString declares it; sent as BIGVARCHAR),
/// and its type as declared (`translate::type_tokens`).
type Decl = (String, bool, u32, bool, bool, StdArc<[Token]>);

struct ParamCtx {
    /// (name without @, string type, engine type)
    decls: Vec<Decl>,
    values: Vec<ParamValue>,
    /// The declarations the statement being translated used, in `$n` order.
    used: parking_lot::Mutex<Vec<usize>>,
}

/// A prepared handle's statement.
#[derive(Clone)]
struct Prepared {
    sql: StdArc<str>,
    decls: Vec<Decl>,
    /// Its place among what the session keeps, where that is counted.
    _kept: Option<StdArc<crate::core::kept::Kept>>,
}

/// What ends with a batch, a piece of dynamic SQL or a procedure.
#[derive(Default)]
struct LocalScope {
    /// Whether `#tables` made here are dropped when it ends (dynamic SQL and
    /// procedures); a batch's last for the connection.
    owns_temps: bool,
    /// Temporary tables to drop at the end: table variables, and the
    /// `#tables` made here when it owns them.
    drop: Vec<String>,
    /// `@name` → the temporary table holding it.
    table_vars: HashMap<String, String>,
    local_cursors: Vec<String>,
}

/// A declared cursor; its rows are read when it is opened.
struct Cursor {
    select: Vec<Token>,
    scroll: bool,
    open: Option<CursorRows>,
}

struct CursorRows {
    fields: Vec<PgField>,
    rows: Vec<Vec<Option<String>>>,
    /// -1 before the first row, `rows.len()` after the last.
    pos: i64,
}

/// A cursor of `sp_cursoropen`. Its rows outlive the request that read them:
/// they count in what its database's sessions keep, where that is counted.
struct ApiCursor {
    cursor: cursors::ServerCursor,
    _kept: Option<crate::core::kept::Kept>,
}

/// An argument of EXEC: its parameter name if named, its value (`None` for
/// DEFAULT), and whether it asks for the parameter's value back (OUTPUT).
struct ProcArg {
    name: Option<String>,
    value: Option<Value>,
    output: bool,
}

struct ProcOutcome {
    status: i32,
    /// (argument index, value) of each OUTPUT argument.
    outputs: Vec<(usize, Value)>,
    flow: Flow,
}

enum Outcome {
    Rows {
        count: u64,
    },
    Done {
        tag: String,
        identity: Option<i64>,
    },
    /// The statement failed; `started` if its COLMETADATA had been sent.
    Failed(PgNotice, bool),
}

struct Session {
    wire: Wire,
    shared: StdArc<Shared>,
    login: ProxiedLogin,
    host: String,
    app: String,
    bridge: Option<PgBridge>,
    vars: HashMap<String, Var>,
    nocount: bool,
    xact_abort: bool,
    implicit_transactions: bool,
    trancount: u32,
    /// The unit the running batch is (`batch_unit`); `None` once a
    /// transaction statement in it took over.
    batch: Option<BatchUnit>,
    /// A compile error ended the batch (`BatchEnd::Compile`).
    batch_compile_error: bool,
    /// The tables the running batch creates (`batch_end`).
    batch_made: Vec<String>,
    savepoints: Vec<String>,
    descriptor: u64,
    next_descriptor: u64,
    last_identity: Option<i64>,
    rowcount: i64,
    last_error: Option<TsqlError>,
    /// The batch or RPC text being run, for the error log.
    current_text: String,
    /// The table the running statement creates, as sent to the engine
    /// (its 2714 names it).
    creating: Option<String>,
    error_number: i32,
    prepared: HashMap<i32, Prepared>,
    /// What its prepared handles take, where that has a limit.
    kept: crate::core::kept::Account,
    next_handle: i32,
    /// Inside an RPC: statement results end with DONEINPROC.
    in_rpc: bool,
    /// Where the status of the last DONE written is, to clear its MORE bit
    /// when it turns out to be the batch's last.
    last_done: Option<usize>,
    /// The client asked for session recovery ([`Session::tell_session_state`]).
    recovery: bool,
    /// What the client was last told: (recoverable, options).
    state_told: (bool, u8),
    state_seq: u32,
    try_depth: usize,
    /// The statements about to run are the client's batch itself, not a
    /// block's or a procedure's: the session's own time limit is for each.
    outermost: bool,
    peer_watch: Option<StdArc<crate::pgwire::PeerWatch>>,
    /// @@NESTLEVEL: how deep in procedure calls.
    nest_level: u32,
    /// What the running procedure's RETURN said.
    return_value: Option<i32>,
    scopes: Vec<LocalScope>,
    cursors: HashMap<String, Cursor>,
    fetch_status: i32,
    temp_seq: u64,
    /// The tables that hold `#tables` and table variables. What no scope
    /// drops lasts until the connection is reset or closed.
    made: MadeTables,
    /// The database's procedures (name, definition), read when a batch
    /// looks at the catalogue.
    routine_cache: Option<Vec<(String, String)>>,
    /// OUTPUT parameters of the RPC call running: (ordinal, name, engine
    /// type, value), sent after its return status.
    rpc_outputs: Vec<(u16, String, u32, Value)>,
    /// What this connection's `#tables` are named with.
    temp_prefix: String,
    /// SET FMTONLY ON: queries answer their columns and no rows; nothing
    /// else runs.
    fmtonly: bool,
    /// SET SHOWPLAN_XML, _ALL or _TEXT ON: a batch answers its plan and
    /// does not run.
    plan: plan::PlanMode,
    /// SET NOEXEC ON: a batch is read and not run, up to its SET NOEXEC OFF.
    noexec: bool,
    /// SET PARSEONLY ON: a batch's syntax is checked and nothing runs.
    parseonly: bool,
    /// SET ROWCOUNT: the most rows a statement answers or writes.
    rowcount_limit: Option<u64>,
    /// [`Self::rowcount_limit`] over the query being forwarded.
    row_limit: Option<u64>,
    /// What the batch asks of the catalogue besides the tables, as read for
    /// it (`read_extras`); `extras_stale` once a statement of it may have
    /// changed that.
    extras: Extras,
    extras_wants: Wants,
    extras_stale: bool,
    /// SET CONTEXT_INFO: 128 bytes, or none set.
    context_info: Option<Vec<u8>>,
    /// The client's address (`ip:port`), for CONNECTIONPROPERTY.
    peer: String,
    /// The cursors the client opened by sp_cursoropen, by their handle.
    server_cursors: HashMap<i32, ApiCursor>,
    /// Where in its text the statement being run starts (`line_at`).
    statement_at: usize,
    /// The table an `INSERT BULK` named, which the next bulk load fills.
    bulk_target: Option<String>,
    /// This connection, as the owner of its `sp_getapplock` locks.
    conn_id: u64,
    /// Whether each `$n` of the statement being forwarded is declared a
    /// number (`inline_params` writes those bare, everything else quoted).
    bound_numbers: Vec<bool>,
    /// The whole-number type each of them is declared, if one.
    bound_wholes: Vec<Option<Whole>>,
    /// The statement being forwarded reads a value of a wider type that is
    /// written in as a bare number ([`Session::reads_wider`]).
    beside_wider: bool,
    /// The declared spellings of tables and columns (`translate::NAMES_TABLE`).
    names: NameCache,
    /// The statement being forwarded's explicit aliases
    /// (`Forward::aliases`): kept as typed in its COLMETADATA.
    aliases: Vec<String>,
    /// The statement being forwarded's columns read with their 100 ns
    /// digit (`Forward::ticks`): sent as their SQL Server time type.
    ticks: Vec<(String, &'static str)>,
    /// Its binary columns of a known length (`Forward::binary_lengths`).
    binary_lengths: Vec<(String, tds::ColType)>,
    /// The statement being forwarded's verb (`INSERT`, `UPDATE`, …), as a
    /// constraint violation's message names it ([`Session::engine_error`]).
    verb: &'static str,
    /// The levels the statement translated last may recurse
    /// (`translate::recursion_levels`), or SQL Server's default: what the
    /// engine's session is told before it runs ([`Session::limit_recursion`]).
    recursion_levels: AtomicU32,
    /// Those of the MERGE under way, for the statements it is run as.
    merge_levels: Option<u32>,
    /// The current database's name as CREATE DATABASE declared it
    /// (`Shared::database_names`); empty until read.
    database_shown: String,
    /// The database the login named, as it named it: a pooled connection's
    /// reset goes back to it, as SQL Server's does after a `USE`.
    login_shown: String,
    /// Ends the connection: `KILL`, and `pg_terminate_backend` of its
    /// session.
    end: StdArc<crate::pgwire::proxied::ClientEnd>,
}

impl Drop for Session {
    fn drop(&mut self) {
        super::applock::release_all(self.conn_id, None);
    }
}

pub(crate) async fn serve_connection(
    base: tds::Base,
    peer: String,
    shared: StdArc<Shared>,
    over_limit: bool,
    // Held until it has.
    logging_in: (crate::pgwire::proxied::LoggingIn, crate::core::arrivals::Arrival),
) -> io::Result<()> {
    #[cfg(unix)]
    let watch = {
        use std::os::fd::AsFd;
        match &base {
            tds::Base::Tcp(s) => crate::pgwire::proxied::peer_watch_of(s.as_fd()),
            tds::Base::Unix(s) => crate::pgwire::proxied::peer_watch_of(s.as_fd()),
        }
    };
    #[cfg(not(unix))]
    let watch = None;
    let mut wire = Wire::new(TdsStream::Plain(tds::Shim::new(base, Vec::new())));
    let deadline = crate::core::arrivals::login_time(shared.config.limits.handshake_timeout);
    let login = crate::core::arrivals::FROM
        .scope(crate::core::arrivals::address_of(&peer), handshake(&mut wire, &shared, over_limit));
    let started = tokio::time::timeout(deadline, login).await;
    let (login_packet, login) = match started {
        Ok(Ok(Some(done))) => done,
        Ok(Ok(None)) => return Ok(()),
        Ok(Err(e)) => return Err(e),
        Err(_) => return Ok(()),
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
        let out = wire.reply();
        tds::message(out, true, 17809, 1, 14, TOO_MANY_CONNECTIONS, SERVER_NAME, 1);
        tds::done(out, tds::TOKEN_DONE, tds::DONE_ERROR, 0, 0);
        return wire.send(tds::PT_REPLY).await;
    }
    // The database a recovered session was in, else the login's.
    let asked = login_packet
        .recovery
        .as_ref()
        .and_then(|r| r.database.clone())
        .filter(|d| {
            // One the login may not see is passed over as one that is gone.
            let ctx = crate::core::policy_hooks::SessionContext {
                role: &login.user,
                database: &login.database,
                protocol: "tds",
                superuser: login.superuser,
            };
            let name = resolve_database(&shared, d);
            shared.catalog.get(&name).is_some()
                && crate::core::policy_hooks::tenancy().may_see_database(&ctx, &name)
        })
        .unwrap_or_else(|| login_packet.database.clone());
    let database = resolve_database(&shared, &asked).to_string();
    let shown = if asked.is_empty() { database.clone() } else { asked.clone() };
    // The database a pooled connection's reset returns to is the login's,
    // not the one a recovered session had moved to.
    let login_database = resolve_database(&shared, &login_packet.database).to_string();
    let login_shown = if login_packet.database.is_empty() { login_database } else { login_packet.database.clone() };
    let conn_id = crate::sqlcompat::next_connection_id();
    let mut session = Session {
        wire,
        shared: shared.clone(),
        login,
        host: login_packet.host.clone(),
        app: login_packet.app.clone(),
        bridge: None,
        vars: HashMap::new(),
        nocount: false,
        xact_abort: false,
        implicit_transactions: false,
        trancount: 0,
        batch: None,
        batch_compile_error: false,
        batch_made: Vec::new(),
        savepoints: Vec::new(),
        descriptor: 0,
        next_descriptor: 1,
        last_identity: None,
        rowcount: 0,
        last_error: None,
        current_text: String::new(),
        creating: None,
        error_number: 0,
        prepared: HashMap::new(),
        kept: Default::default(),
        next_handle: 1,
        in_rpc: false,
        last_done: None,
        try_depth: 0,
        outermost: false,
        peer_watch: watch,
        nest_level: 0,
        return_value: None,
        scopes: Vec::new(),
        cursors: HashMap::new(),
        fetch_status: -1,
        temp_seq: 0,
        made: MadeTables::default(),
        routine_cache: None,
        rpc_outputs: Vec::new(),
        temp_prefix: crate::sqlcompat::temp_table_prefix("tds", conn_id),
        fmtonly: false,
        plan: plan::PlanMode::Off,
        noexec: false,
        parseonly: false,
        rowcount_limit: None,
        row_limit: None,
        extras: Extras::default(),
        extras_wants: Wants::default(),
        extras_stale: false,
        context_info: None,
        peer: peer.clone(),
        server_cursors: HashMap::new(),
        statement_at: 0,
        bulk_target: None,
        recursion_levels: AtomicU32::new(DEFAULT_LEVELS),
        merge_levels: None,
        conn_id,
        login_shown,
        bound_numbers: Vec::new(),
        bound_wholes: Vec::new(),
        beside_wider: false,
        names: NameCache::default(),
        aliases: Vec::new(),
        ticks: Vec::new(),
        binary_lengths: Vec::new(),
        verb: "INSERT",
        database_shown: String::new(),
        recovery: login_packet.recovery.is_some(),
        state_told: (true, 0),
        state_seq: 0,
        end: Default::default(),
    };
    // A client reconnecting a connection that broke (a server restart under
    // a pool) says what its session was: the options are set again here.
    if let Some(options) = login_packet.recovery.as_ref().and_then(|r| r.options) {
        session.nocount = options & 1 != 0;
        session.xact_abort = options & 2 != 0;
        session.implicit_transactions = options & 4 != 0;
    }
    let packet_size = match login_packet.packet_size {
        0 => tds::DEFAULT_PACKET,
        n => (n as usize).clamp(512, tds::MAX_PACKET),
    };
    match session.open(&database).await {
        Ok(()) => {
            crate::pgwire::left_tables::claim(&session.login.user, || session.later());
            let out = session.wire.reply();
            tds::env_change_text(out, 1, &shown, "master");
            tds::message(
                out,
                false,
                5701,
                2,
                0,
                &format!("Changed database context to '{shown}'."),
                SERVER_NAME,
                1,
            );
            tds::env_change_bytes(out, 7, &tds::COLLATION, &[]);
            tds::env_change_text(out, 2, "us_english", "");
            tds::login_ack(out);
            tds::env_change_text(
                out,
                4,
                &packet_size.to_string(),
                &tds::DEFAULT_PACKET.to_string(),
            );
            if login_packet.wants_features {
                tds::feature_ext_ack(out, session.recovery);
            }
            tds::done(out, tds::TOKEN_DONE, 0, 0, 0);
            session.wire.send(tds::PT_REPLY).await?;
            session.wire.packet_size = packet_size;
            session.wire.max_message = tds::MAX_MESSAGE;
        }
        Err(e) => {
            let out = session.wire.reply();
            tds::message(out, true, e.number, e.state, 14, &e.message, SERVER_NAME, 1);
            tds::done(out, tds::TOKEN_DONE, tds::DONE_ERROR, 0, 0);
            session.wire.send(tds::PT_REPLY).await?;
            return Ok(());
        }
    }
    let end = session.end.clone();
    let result = tokio::select! {
        biased;
        done = session.request_loop() => done,
        // Ended, and still waiting for a client that does not read.
        _ = end.overdue() => Ok(()),
    };
    session.wire.stop_listening();
    let clean = result.is_ok() && !end.is_ended();
    let (bridge, made) = (session.bridge.take(), std::mem::take(&mut session.made));
    let later = (!made.is_empty()).then(|| session.later());
    Box::pin(end_session(bridge, made, clean, later)).await;
    // (A client that does not read would keep its place.)
    let wait = if end.is_ended() || result.is_err() { 1 } else { 10 };
    let _ = tokio::time::timeout(std::time::Duration::from_secs(wait), session.wire.stream.shutdown()).await;
    let _ = peer;
    result
}

/// PRELOGIN, TLS and LOGIN7. `None` when the client was refused (and told).
async fn handshake(
    wire: &mut Wire,
    shared: &StdArc<Shared>,
    over_limit: bool,
) -> io::Result<Option<(tds::Login, ProxiedLogin)>> {
    let tls_available = shared.acceptor.is_some();
    let first = wire.peek_byte().await?;
    if first == 0x16 {
        // TDS 8.0: TLS first, then PRELOGIN inside it.
        let Some(acceptor) = shared.acceptor.clone() else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "TDS 8.0 client, but TLS is not configured",
            ));
        };
        upgrade(wire, acceptor, true).await?;
        let prelogin = wire.read().await?;
        if prelogin.kind != tds::PT_PRELOGIN {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "PRELOGIN was expected",
            ));
        }
        wire.reply()
            .extend_from_slice(&tds::prelogin_reply(tds::ENCRYPT_ON));
        wire.send(tds::PT_REPLY).await?;
    } else {
        let prelogin = wire.read().await?;
        if prelogin.kind != tds::PT_PRELOGIN {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "PRELOGIN was expected",
            ));
        }
        let client = tds::prelogin_encryption(&prelogin.payload);
        let (reply, encrypt) = if !tls_available || wire.stream.is_unix() {
            (tds::ENCRYPT_NOT_SUP, false)
        } else if client == tds::ENCRYPT_NOT_SUP {
            if shared.config.tls == MsTls::Require {
                (tds::ENCRYPT_REQ, false)
            } else {
                (tds::ENCRYPT_NOT_SUP, false)
            }
        } else if client == tds::ENCRYPT_OFF {
            // The client did not ask for encryption. Login-only encryption is
            // not offered, so under `require` the whole connection is
            // encrypted, and otherwise none of it (as pgwire's `prefer`).
            if shared.config.tls == MsTls::Require {
                (tds::ENCRYPT_REQ, true)
            } else {
                (tds::ENCRYPT_NOT_SUP, false)
            }
        } else {
            (tds::ENCRYPT_ON, true)
        };
        wire.reply().extend_from_slice(&tds::prelogin_reply(reply));
        wire.send(tds::PT_REPLY).await?;
        if reply == tds::ENCRYPT_REQ && !encrypt {
            return Ok(None);
        }
        if encrypt {
            upgrade(wire, shared.acceptor.clone().unwrap(), false).await?;
        }
    }

    let message = wire.read().await?;
    if message.kind != tds::PT_LOGIN7 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "LOGIN7 was expected",
        ));
    }
    let login = tds::parse_login7(&message.payload)?;
    let refuse = |wire: &mut Wire, number: i32, text: &str| {
        let out = wire.reply();
        tds::message(out, true, number, 1, 14, text, SERVER_NAME, 1);
        tds::done(out, tds::TOKEN_DONE, tds::DONE_ERROR, 0, 0);
    };
    if over_limit {
        refuse(
            wire,
            17809,
            TOO_MANY_CONNECTIONS,
        );
        wire.send(tds::PT_REPLY).await?;
        return Ok(None);
    }
    if shared.config.tls == MsTls::Require && !wire.stream.is_tls() && !wire.stream.is_unix() {
        refuse(
            wire,
            18456,
            "Login failed: this server requires an encrypted connection.",
        );
        wire.send(tds::PT_REPLY).await?;
        return Ok(None);
    }
    if login.integrated {
        refuse(
            wire,
            18452,
            "Login failed. Windows authentication is not supported; use SQL Server authentication.",
        );
        wire.send(tds::PT_REPLY).await?;
        return Ok(None);
    }
    let database_name = resolve_database(shared, &login.database).to_string();
    // Under a tenancy policy an unknown database is refused as a wrong
    // password is, after the same work: before login nobody is told which
    // customers this server has. The role is then looked up in the default
    // database and whatever that finds is not taken. (A front-end node
    // checks no password itself, so it has no such answer to give.)
    let quiet = crate::core::policy_hooks::installed() && crate::pgwire::proxied::upstream().is_none();
    let found = shared.catalog.get(&database_name);
    let exists = found.is_some();
    let looked_in = found.or_else(|| {
        if quiet { shared.catalog.get(shared.catalog.default_name()) } else { None }
    });
    let Some(database) = looked_in else {
        refuse(
            wire,
            4060,
            &format!(
                "Cannot open database \"{database_name}\" requested by the login. The login failed."
            ),
        );
        wire.send(tds::PT_REPLY).await?;
        return Ok(None);
    };
    let method = if wire.stream.is_unix() {
        shared
            .config
            .socket
            .as_ref()
            .and_then(|s| s.auth)
            .unwrap_or(shared.config.auth)
    } else {
        shared.config.auth
    };
    let principal = match method {
        // As the named role, with its attributes (`auth::trust_login`).
        MsAuth::Trust => match crate::auth::trust_login(&database, &login.user, Some(&shared.config.bootstrap_user)).await {
            Ok(superuser) if exists => ProxiedLogin {
                user: login.user.clone(),
                superuser,
                authenticated: false,
                database: database_name.clone(),
                verifier: None,
                bootstrap_user: Some(shared.config.bootstrap_user.clone()),
                upstream_password: None,
            },
            _ => {
                refuse(wire, 18456, &format!("Login failed for user '{}'.", login.user));
                wire.send(tds::PT_REPLY).await?;
                return Ok(None);
            }
        },
        // A front-end node (B4.7) holds no roles: the login's password goes
        // to the gateway, which checks it.
        MsAuth::Password if crate::pgwire::proxied::upstream().is_some() => ProxiedLogin {
            user: login.user.clone(),
            superuser: false,
            authenticated: true,
            database: database_name.clone(),
            verifier: None,
            bootstrap_user: None,
            upstream_password: Some(crate::pgwire::proxied::Secret(login.password.clone())),
        },
        MsAuth::Password => {
            let role = crate::auth::lookup_role(&database, &login.user).await.filter(|_| exists);
            let verifier = role.as_ref().and_then(|r| r.verifier.clone());
            let may = role.as_ref().is_some_and(|r| r.can_login);
            // The password first, whatever the role is: a refusal that
            // skipped it came back sooner. A role with no password is not
            // one with an empty password: nothing logs in as it.
            let blocking = tokio::runtime::Handle::current();
            let proven =
                crate::auth::check_password(&blocking, &database_name, verifier.clone(), &login.user, &login.password)
                    .await;
            if !proven || !may {
                refuse(
                    wire,
                    18456,
                    &format!("Login failed for user '{}'.", login.user),
                );
                wire.send(tds::PT_REPLY).await?;
                return Ok(None);
            }
            // RD3: an md5 verifier's login is warned about.
            crate::auth::warn_if_md5_login(verifier.as_ref(), &login.user, &database_name, "tds");
            ProxiedLogin {
                user: login.user.clone(),
                superuser: role.as_ref().map(|r| r.is_superuser).unwrap_or(false),
                authenticated: true,
                database: database_name.clone(),
                verifier: role.and_then(|r| r.verifier).map(|v| v.to_stored()),
                bootstrap_user: None,
                upstream_password: None,
            }
        }
    };
    Ok(Some((login, principal)))
}

/// TLS over the connection: inside PRELOGIN packets for the handshake
/// (TDS 7.x), or directly (TDS 8.0).
async fn upgrade(
    wire: &mut Wire,
    acceptor: tokio_rustls::TlsAcceptor,
    strict: bool,
) -> io::Result<()> {
    let buffered = wire.take_buffered();
    let stream = std::mem::replace(&mut wire.stream, TdsStream::Upgrading);
    let TdsStream::Plain(mut shim) = stream else {
        return Err(io::Error::other("TLS asked for twice"));
    };
    if !buffered.is_empty() {
        shim = tds::Shim::new(shim.base, buffered);
    }
    shim.passthrough = strict;
    let mut tls = acceptor
        .accept(shim)
        .await
        .map_err(|e| io::Error::new(io::ErrorKind::ConnectionAborted, e.to_string()))?;
    tls.get_mut().0.passthrough = true;
    wire.stream = TdsStream::Tls(Box::new(tls));
    Ok(())
}

/// A session's view, for the translator: its variables, and the parameters
/// of the statement in hand.
struct Scope<'a> {
    s: &'a Session,
    params: Option<&'a ParamCtx>,
}

impl Env for Scope<'_> {
    fn shown(&self, relation: &str, column: Option<&str>) -> Option<String> {
        self.s.names.shown(relation, column.unwrap_or(""))
    }
    fn shown_object(&self, name: &str) -> Option<String> {
        self.s.names.objects.get(engine_key(name).as_ref()).cloned()
    }
    fn case_insensitive(&self) -> bool {
        self.s.shared.config.case_insensitive
    }
    fn database(&self) -> &Arc<Database> {
        &self.s.bridge.as_ref().unwrap().database
    }
    fn database_name(&self) -> &str {
        if self.s.database_shown.is_empty() {
            &self.s.bridge.as_ref().unwrap().database_name
        } else {
            &self.s.database_shown
        }
    }
    fn user(&self) -> &str {
        &self.s.login.user
    }
    fn guid_order(&self) -> bool {
        self.s.shared.config.guid_order
    }
    fn default_database(&self) -> Option<String> {
        Some(self.s.shared.catalog.default_name().to_string())
    }
    fn databases(&self) -> Vec<String> {
        let ctx = crate::core::policy_hooks::SessionContext {
            role: &self.s.login.user,
            // The catalogue's name for it, not the one it was declared with
            // (`database_name`), which the policy does not know.
            database: &self.s.bridge.as_ref().unwrap().database_name,
            protocol: "tds",
            superuser: self.s.login.superuser,
        };
        let visible = crate::core::policy_hooks::visible_databases(&ctx, self.s.shared.catalog.names());
        // Each as it was declared (`CREATE DATABASE [MyApp]`).
        let shown = self.s.shared.database_names.lock();
        visible.into_iter().map(|n| shown.as_ref().and_then(|m| m.get(&n).cloned()).unwrap_or(n)).collect()
    }
    fn variable(&self, name: &str) -> Option<Value> {
        self.s.vars.get(name).map(|v| v.value.clone())
    }
    fn variable_is_ansi(&self, name: &str) -> bool {
        self.s.vars.get(name).is_some_and(|v| v.ansi)
    }
    fn param_text(&self, name: &str) -> Option<Option<String>> {
        let p = self.params?;
        let k = p.decls.iter().position(|d| d.0 == name)?;
        Some(match p.values.get(k)? {
            tds::ParamValue::Null => None,
            tds::ParamValue::Text(t) => Some(t.clone()),
            tds::ParamValue::Bytes(b) => Some(String::from_utf8_lossy(b).into_owned()),
        })
    }
    fn declared_type(&self, name: &str) -> Option<StdArc<[Token]>> {
        let of_params = self.params.and_then(|p| p.decls.iter().find(|d| d.0 == name));
        let ty = of_params.map(|d| &d.5).or_else(|| self.s.vars.get(name).map(|v| &v.declared))?;
        (!ty.is_empty()).then(|| ty.clone())
    }
    fn param(&self, name: &str) -> Option<ParamSlot> {
        let p = self.params?;
        let k = p.decls.iter().position(|d| d.0 == name)?;
        let mut used = p.used.lock();
        let index = match used.iter().position(|u| *u == k) {
            Some(i) => i,
            None => {
                used.push(k);
                used.len() - 1
            }
        };
        Some(ParamSlot {
            index,
            string: p.decls[k].1,
            ansi: p.decls[k].4,
        })
    }
    fn system(&self, name: &str) -> Option<Value> {
        let s = self.s;
        Some(match name {
            "version" => Value::Str(VERSION_TEXT.into()),
            "spid" => Value::Int(
                s.bridge
                    .as_ref()
                    .map(|b| b.pid as i64 & 0x7fff)
                    .unwrap_or(0),
            ),
            "rowcount" => Value::Int(s.rowcount),
            "identity" => s
                .last_identity
                .map(|v| Value::Num(v.to_string()))
                .unwrap_or(Value::Null),
            "trancount" => Value::Int(s.trancount as i64),
            "error" => Value::Int(s.error_number as i64),
            "servername" => Value::Str(SERVER_NAME.into()),
            "servicename" => Value::Str("MSSQLSERVER".into()),
            "language" => Value::Str("us_english".into()),
            "datefirst" => Value::Int(7),
            "max_precision" => Value::Int(38),
            "options" => Value::Int(5496),
            "lock_timeout" => Value::Int(-1),
            "textsize" => Value::Int(2147483647),
            "microsoftversion" => Value::Int(0x10000FA0),
            "langid" => Value::Int(0),
            "nestlevel" => Value::Int(s.nest_level as i64),
            "procid" => Value::Int(0),
            "fetch_status" => Value::Int(s.fetch_status as i64),
            "dbts" => Value::Bytes(vec![0; 8]),
            _ => return None,
        })
    }
    fn extras(&self) -> std::borrow::Cow<'_, Extras> {
        // Not read for this text: a plain login sees nothing by them, never
        // what `Extras::default` leaves open.
        if !self.s.extras_wants.any && !self.s.login.superuser {
            return std::borrow::Cow::Owned(Extras {
                visible: Some(Default::default()),
                defined: Some(Default::default()),
                ..Extras::default()
            });
        }
        std::borrow::Cow::Borrowed(&self.s.extras)
    }
    fn connection_property(&self, name: &str) -> Value {
        let local = self.s.wire.stream.is_unix();
        let text = |t: &str| Value::Str(t.to_string());
        match name {
            "net_transport" => text(if local { "Shared memory" } else { "TCP" }),
            "physical_net_transport" => text(if local { "Shared memory" } else { "TCP" }),
            "protocol_type" => text("TSQL"),
            "auth_scheme" => text("SQL"),
            "client_net_address" if local => text("<local machine>"),
            "client_net_address" => {
                self.s.peer.parse::<std::net::SocketAddr>().map_or(Value::Null, |a| Value::Str(a.ip().to_string()))
            }
            // The server's own address is not told.
            _ => Value::Null,
        }
    }
    fn routines(&self) -> Vec<(String, String)> {
        self.s.routine_cache.clone().unwrap_or_default()
    }
    fn temp_name(&self, name: &str) -> String {
        self.s.temp_name(name)
    }
    fn function(&self, name: &str) -> Option<Value> {
        let s = self.s;
        let e = s.last_error.as_ref();
        Some(match name {
            "SCOPE_IDENTITY" | "IDENT_CURRENT" => s
                .last_identity
                .map(|v| Value::Num(v.to_string()))
                .unwrap_or(Value::Null),
            "ROWCOUNT_BIG" => Value::Int(s.rowcount),
            "HOST_NAME" => Value::Str(s.host.clone()),
            "APP_NAME" => Value::Str(s.app.clone()),
            "ERROR_MESSAGE" => e
                .map(|e| Value::Str(e.message.clone()))
                .unwrap_or(Value::Null),
            "ERROR_NUMBER" => e
                .map(|e| Value::Int(e.number as i64))
                .unwrap_or(Value::Null),
            "ERROR_SEVERITY" => e.map(|e| Value::Int(e.class as i64)).unwrap_or(Value::Null),
            "ERROR_STATE" => e.map(|e| Value::Int(e.state as i64)).unwrap_or(Value::Null),
            "ERROR_LINE" => e.map(|e| Value::Int(e.line.max(1) as i64)).unwrap_or(Value::Null),
            "ERROR_PROCEDURE" => Value::Null,
            "XACT_STATE" => Value::Int((s.trancount > 0) as i64),
            "IS_SRVROLEMEMBER" | "IS_MEMBER" => {
                Value::Int(s.login.superuser as i64)
            }
            "HAS_DBACCESS" => Value::Int(1),
            "SESSIONPROPERTY" => Value::Int(1),
            "CONTEXT_INFO" => s.context_info.clone().map_or(Value::Null, Value::Bytes),
            _ => return None,
        })
    }
}

/// Room to read a long batch (`large_memory::text_need`), held while it is
/// taken apart: the engine asks for its own once the statement is sent.
async fn room_to_read(database: &str, text: &str) -> Result<Option<crate::core::large_memory::Room>, TsqlError> {
    use crate::core::large_memory::{room_for_text_in, text_need_by};
    let need = text_need_by(text.as_bytes(), lex::skip);
    if need == 0 {
        return Ok(None);
    }
    match Box::pin(room_for_text_in(database, text.len() as u64, need)).await {
        Ok(room) => Ok(Some(room)),
        Err(e) => Err(error_from_engine(&PgNotice { code: "53200".into(), message: e.to_string(), ..Default::default() })),
    }
}

/// A PostgreSQL error in SQL Server's numbering; the PostgreSQL code is kept.
fn error_from_engine(n: &PgNotice) -> TsqlError {
    // Past its MAXRECURSION (`Session::limit_recursion`), which does not
    // count the anchor's level.
    if let Some(levels) = crate::core::rql::cte::recursion_stopped_after(&n.message) {
        let message = format!(
            "The statement terminated. The maximum recursion {} has been exhausted before statement completion. (SQLSTATE {})",
            levels.saturating_sub(1),
            n.code
        );
        return TsqlError::new(530, message);
    }
    let (number, class): (i32, u8) = match n.code.as_str() {
        "23505" => (2627, 14),
        "23502" => (515, 16),
        "23503" | "23001" => (547, 16),
        "23514" | "23P01" => (547, 16),
        // A view's WITH CHECK OPTION.
        "44000" => (550, 16),
        "42P01" => (208, 16),
        "42703" => (207, 16),
        "42601" => (102, 15),
        "42P07" => (2714, 16),
        "42701" => (2705, 16),
        // `float % int`: SQL Server's 402, raised compiling the batch.
        "42883" if n.message.starts_with("operator does not exist") => (402, 16),
        "42883" => (195, 15),
        "42501" => (229, 14),
        "3D000" => (911, 16),
        "42P04" => (1801, 16),
        "40001" | "40P01" => (1205, 13),
        "55P03" => (1222, 16),
        "57014" => (3980, 16),
        "54001" => (191, 15),
        // "Could not allocate space …": the database's limit or the disk's.
        "53100" => (1105, 17),
        "22001" => (2628, 16),
        "22003" => (8115, 16),
        "22012" => (8134, 16),
        "22P02" => (245, 16),
        // A date or time that is none: SQL Server's 241.
        "22007" | "22008" => (241, 16),
        "0A000" => (40000, 16),
        "25P02" | "25P03" => (3998, 16),
        // The connection was ended: `KILL`, `pg_terminate_backend`.
        "57P01" => (596, 21),
        // What is prepared through a session may take no more memory.
        crate::core::kept::Full::SQLSTATE if n.message.contains("prepared statements") => (701, 17),
        _ => (50000, 16),
    };
    // A NOT NULL column added with no DEFAULT to a table with rows: SQL
    // Server's 4901, not an INSERT's 515.
    let number = if number == 515 && n.message.contains("\" of relation \"") && n.message.ends_with("contains null values") {
        4901
    } else if n.message.contains("\" depends on column \"") {
        // The index on a column ALTER COLUMN would retype: SQL Server's 5074.
        5074
    } else {
        number
    };
    let mut message = n.message.clone();
    if let Some(d) = &n.detail {
        message.push_str(": ");
        message.push_str(d);
    }
    // SQL Server's wording first where its message is fixed text, the
    // engine's after it (rasterizeddb-ed's SQL Server 2022 diffs).
    let lead = match number {
        241 => Some("Conversion failed when converting date and/or time from character string.".to_string()),
        // SQL Server 2022 names the table, column and value; the engine's
        // message has none of them.
        2628 => Some("String or binary data would be truncated.".to_string()),
        596 => Some("Cannot continue the execution because the session is in the kill state.".to_string()),
        8115 => {
            let ty = match n.message.split_whitespace().next() {
                Some("integer") => "int",
                Some("smallint") => "smallint",
                Some("bigint") => "bigint",
                Some("numeric") => "numeric",
                _ => "the target type",
            };
            Some(format!("Arithmetic overflow error converting expression to data type {ty}."))
        }
        _ => None,
    };
    if let Some(lead) = lead {
        message = format!("{lead} ({message})");
    }
    if !n.code.is_empty() {
        message.push_str(&format!(" (SQLSTATE {})", n.code));
    }
    TsqlError {
        number,
        class,
        state: 1,
        message,
        line: 0,
    }
}

/// The table a `CREATE TABLE [IF NOT EXISTS] name …` statement makes: its
/// last name part, unquoted.
fn created_table(sql: &str) -> Option<String> {
    let mut words = sql.split_whitespace();
    if !words.next()?.eq_ignore_ascii_case("CREATE") {
        return None;
    }
    let mut w = words.next()?;
    if w.eq_ignore_ascii_case("TEMP") || w.eq_ignore_ascii_case("TEMPORARY") || w.eq_ignore_ascii_case("UNLOGGED") {
        w = words.next()?;
    }
    if !w.eq_ignore_ascii_case("TABLE") {
        return None;
    }
    let mut name = words.next()?;
    if name.eq_ignore_ascii_case("IF") {
        words.next()?;
        words.next()?;
        name = words.next()?;
    }
    let name = name.split('(').next()?;
    let last = name.rsplit('.').next()?.trim_matches('"');
    (!last.is_empty()).then(|| last.to_string())
}

/// The `"…"`-quoted names of an engine message, in order.
fn quoted_names(message: &str) -> Vec<&str> {
    message.split('"').skip(1).step_by(2).collect()
}

/// A duplicate's values from its DETAIL (`Key (a, b)=(x, 2) already exists.`), as
/// SQL Server lists them (`x, 2`).
fn duplicate_values(detail: &str) -> Option<String> {
    let (columns, values) = detail.strip_prefix("Key (")?.split_once(")=(")?;
    // A case-insensitive key compares its folded companion, whose value is
    // not the one written: none shown rather than a wrong one.
    if columns.contains("__ci_") || columns.contains("__cia_") {
        return None;
    }
    values.strip_suffix(") already exists.").map(str::to_string)
}

/// A time parameter's type as bound: none (read as its text, as a literal
/// is), where `timestamp` rounded a `datetime2(7)` value to microseconds
/// before its seventh digit could be kept (`__rdb_t7_digit`).
fn untyped_time(oid: u32) -> u32 {
    if matches!(oid, 1114 | 1184 | 1083) { 0 } else { oid }
}

fn isolation_words(level: u8) -> Option<&'static str> {
    Some(match level {
        1 => "READ UNCOMMITTED",
        2 => "READ COMMITTED",
        3 => "REPEATABLE READ",
        4 | 5 => "SERIALIZABLE",
        _ => return None,
    })
}

/// A value fetched from the engine, typed by its column.
fn value_of(oid: u32, text: Option<String>) -> Value {
    match text {
        None => Value::Null,
        Some(t) => match oid {
            20 | 21 | 23 => t.parse().map(Value::Int).unwrap_or(Value::Str(t)),
            16 => Value::Int((t == "t" || t == "true") as i64),
            700 | 701 | 1700 => Value::Num(t),
            _ => Value::Str(t),
        },
    }
}

/// A whole-number type a parameter is declared: the engine type its value is
/// sent as, and the values it holds.
type Whole = (u32, std::ops::RangeInclusive<i64>);

/// `None` for a type that is no whole number. The engine has no parameter
/// type of a tinyint's width: a smallint, as its arithmetic over a tinyint
/// column gives.
fn whole_type(declared: &[Token]) -> Option<Whole> {
    Some(match declared.first()?.upper()?.as_str() {
        "TINYINT" => (21, 0..=i64::from(u8::MAX)),
        "SMALLINT" => (21, i64::from(i16::MIN)..=i64::from(i16::MAX)),
        "INT" | "INTEGER" => (23, i64::from(i32::MIN)..=i64::from(i32::MAX)),
        "BIGINT" => BIGINT,
        _ => return None,
    })
}

const BIGINT: Whole = (20, i64::MIN..=i64::MAX);

/// Whether a value of the type `declared` is wider than an int, though the
/// number it is written as may read as one.
fn wider_than_int(declared: &[Token]) -> bool {
    declared.first().and_then(|t| t.upper()).is_some_and(|ty| {
        matches!(ty.as_str(), "BIGINT" | "DECIMAL" | "NUMERIC" | "DEC" | "MONEY" | "SMALLMONEY" | "FLOAT" | "REAL")
    })
}

/// The engine type a parameter declared a number is parsed with: a whole
/// number's declared one, so that `@p + 1` over an int is an int, and
/// overflows as one. A value past its declared type stays a bigint, and a
/// fraction a numeric: neither is cut. 0 for what does not read as a number.
/// A NULL (`value` of `None`) has its type where `nulls`.
fn number_oid(value: Option<&str>, whole: Option<&Whole>, nulls: bool) -> u32 {
    let Some(t) = value.map(str::trim) else {
        return whole.filter(|_| nulls).map_or(0, |w| w.0);
    };
    if let Ok(n) = t.parse::<i64>() {
        whole.filter(|w| w.1.contains(&n)).map_or(20, |w| w.0)
    } else if !t.is_empty() && t.parse::<f64>().is_ok_and(f64::is_finite) {
        1700
    } else {
        0
    }
}

/// `@a int, @b nvarchar(10) OUTPUT` as (name, string, oid).
fn parse_declarations(text: &str) -> Result<Vec<Decl>, TsqlError> {
    let tokens = lex::lex(text).map_err(|e| TsqlError::syntax(e.0))?;
    let mut out = Vec::new();
    for part in split_commas(&tokens) {
        let Some(Tok::UserVar(name)) = part.first().map(|t| &t.tok) else {
            if part.is_empty() {
                continue;
            }
            return Err(TsqlError::syntax(format!(
                "Incorrect syntax in the parameter list '{text}'."
            )));
        };
        let ty = part.get(1).and_then(|t| t.upper()).unwrap_or_default();
        let declared = translate::type_tokens(&part[1 + usize::from(kw(&part, 1, "AS"))..]);
        let string = matches!(
            ty.as_str(),
            "CHAR" | "NCHAR" | "VARCHAR" | "NVARCHAR" | "TEXT" | "NTEXT" | "SYSNAME" | "XML"
        );
        let oid = match ty.as_str() {
            "VARBINARY" | "BINARY" | "IMAGE" => 17,
            _ => 0,
        };
        let number = matches!(
            ty.as_str(),
            "TINYINT" | "SMALLINT" | "INT" | "INTEGER" | "BIGINT" | "DECIMAL" | "DEC" | "NUMERIC" | "MONEY" | "SMALLMONEY" | "FLOAT" | "REAL"
        );
        let ansi = matches!(ty.as_str(), "CHAR" | "VARCHAR" | "TEXT");
        out.push((name.clone(), string, oid, number, ansi, declared));
    }
    Ok(out)
}

/// The engine session's next message. The client is listened to meanwhile:
/// its attention, or its leaving, cancels what runs. Read only when the
/// request was over, an attention cancelled nothing.
async fn answer<'a>(bridge: &'a mut PgBridge, wire: &mut Wire) -> io::Result<Frame<'a>> {
    if !bridge.ready() {
        let (pid, key) = (bridge.pid, bridge.key);
        let filled = bridge.fill();
        tokio::pin!(filled);
        loop {
            let listening = wire.listening();
            tokio::select! {
                biased;
                done = &mut filled => {
                    done?;
                    break;
                }
                stop = wire.heard(), if listening => {
                    if stop {
                        crate::pgwire::proxied::cancel(pid, key);
                    }
                }
            }
        }
    }
    bridge.take()
}

/// Whether the client asks now that what runs stop, looked at without
/// waiting: rows that are always there leave [`answer`] no other moment.
async fn asks_to_stop(wire: &mut Wire) -> bool {
    if !wire.listening() {
        return false;
    }
    tokio::select! {
        biased;
        stop = wire.heard() => stop,
        _ = std::future::ready(()) => false,
    }
}

/// Waits `span`, or with none only lets the thread's other tasks run.
async fn pause(span: std::time::Duration) {
    if span.is_zero() {
        tokio::task::yield_now().await;
    } else {
        tokio::time::sleep(span).await;
    }
}

impl Session {
    fn bridge(&mut self) -> &mut PgBridge {
        self.bridge.as_mut().expect("an open session has a bridge")
    }

    /// A batch or an RPC begins ([`PgBridge::begin_whole`]). A client that
    /// asked to stop already is not listened to again, so it is told here.
    fn begin_whole(&mut self) -> bool {
        let began = self.bridge().begin_whole();
        if began && self.wire.stop_asked() {
            let bridge = self.bridge();
            crate::pgwire::proxied::cancel(bridge.pid, bridge.key);
        }
        began
    }

    /// Before each statement of a batch, so on every turn of a loop: the
    /// error when the batch must stop. No TRY handles it ([`Self::stopped`]).
    async fn step(&mut self) -> Result<(), TsqlError> {
        if self.bridge().step_due() { self.wait_a_turn(std::time::Duration::ZERO).await } else { Ok(()) }
    }

    /// Waits up to `span`, listening to the client; the error when the batch
    /// must stop.
    async fn wait_a_turn(&mut self, span: std::time::Duration) -> Result<(), TsqlError> {
        let listening = self.wire.listening();
        let stop = tokio::select! {
            biased;
            stop = self.wire.heard(), if listening => stop,
            _ = pause(span) => false,
        };
        let bridge = self.bridge();
        if stop {
            crate::pgwire::proxied::cancel(bridge.pid, bridge.key);
        }
        bridge.look().map_err(|n| error_from_engine(&n))
    }

    /// `WAITFOR`: a wait that ends with the batch.
    async fn wait(&mut self, span: std::time::Duration) -> Result<(), TsqlError> {
        let end = std::time::Instant::now() + span;
        loop {
            let left = end.saturating_duration_since(std::time::Instant::now());
            if left.is_zero() {
                return Ok(());
            }
            self.wait_a_turn(left.min(crate::core::cancel::SLEEP_SLICE)).await?;
        }
    }

    /// The error that stopped the batch, if one did: its limit, the client's
    /// attention, or its leaving. Nothing more of the batch runs.
    fn stopped(&mut self) -> Option<TsqlError> {
        self.bridge().over().map(|n| error_from_engine(&n))
    }

    /// Runs `read`, a pass over about `bytes` bytes of a client's text, as
    /// the statement it is part of ([`PgBridge::reading`]).
    fn reading<T>(&self, bytes: usize, read: impl FnOnce() -> Result<T, TsqlError>) -> Result<T, TsqlError> {
        match &self.bridge {
            Some(b) => b.reading(bytes, read).map_err(|n| error_from_engine(&n))?,
            None => read(),
        }
    }

    /// `pass` over `tokens` under the statement's signal, with what the
    /// session knows.
    fn translated<T>(
        &self,
        tokens: Vec<Token>,
        params: Option<&ParamCtx>,
        pass: impl FnOnce(Vec<Token>, &dyn Env) -> Result<T, TsqlError>,
    ) -> Result<T, TsqlError> {
        // The statement's own, else its MERGE's: no later one keeps it.
        // A view is made of its query, not of its rows, which the engine may
        // read for their columns: how deep is for its readers to say.
        let view = (kw(&tokens, 0, "CREATE") || kw(&tokens, 0, "ALTER")) && tokens.iter().take(4).any(|t| t.is_word("VIEW"));
        let levels = translate::recursion_levels(&tokens)?.or(self.merge_levels);
        let levels = levels.unwrap_or(if view { u32::MAX } else { DEFAULT_LEVELS });
        self.recursion_levels.store(levels, Ordering::Relaxed);
        self.reading(tokens.len() * 4, || pass(tokens, &Scope { s: self, params }))
    }

    /// Before the statement translated last runs: tells the engine's session
    /// how deep it may recurse, when that is not what the last one had.
    /// A read for the columns alone has no limit (`u32::MAX`): SQL Server runs
    /// nothing to describe a query, the engine a recursive CTE.
    async fn limit_recursion(&mut self) -> Result<(), PgNotice> {
        let levels = *self.recursion_levels.get_mut();
        self.bridge().limit_recursion(levels).await
    }

    /// The tokens of a client's batch, refused when it nests too deep.
    fn tokens_of(&self, text: &str) -> Result<Vec<Token>, TsqlError> {
        self.reading(text.len(), || match lex::refuse_nesting(text) {
            Some((_, message)) => Err(TsqlError::new(191, message)),
            None => lex::lex(text).map_err(|e| TsqlError::syntax(e.0)),
        })
    }

    /// The statements of a batch ([`translate::parse_batch`]).
    fn statements_of(&self, tokens: &[Token]) -> Result<Vec<Stmt>, TsqlError> {
        self.reading(tokens.len() * 4, || translate::parse_batch(tokens))
    }

    fn bridge_options(&self, database: &str) -> BridgeOptions {
        let mut parameters = HashMap::new();
        parameters.insert("database".to_string(), database.to_string());
        BridgeOptions {
            login: self.login.clone(),
            limits: self.shared.config.limits,
            watch: self.peer_watch.clone(),
            parameters,
            lenient_booleans: false,
            implicit_assignment: true,
            room_given: false,
            port: Some("tds"),
            end: Some(self.end.clone()),
        }
    }

    /// `writes`, then `read`, on the default database: where databases'
    /// declared names are kept, whichever this session is in. Over a bridge
    /// of its own when the session is elsewhere. `None` when it could not
    /// be reached or the read failed.
    async fn on_default(&mut self, writes: &[String], read: Option<&str>) -> Option<Vec<Vec<Option<String>>>> {
        let default = self.shared.catalog.default_name().to_string();
        let away = self.bridge.as_ref().is_some_and(|b| b.database_name != default);
        let main = if away {
            let side = PgBridge::open(self.shared.catalog.clone(), &default, self.bridge_options(&default)).await.ok()?;
            Some(self.bridge.replace(side))
        } else {
            None
        };
        // The front end's own statements on its catalogue (`NAMES_TABLE`),
        // announced as such: a client's are refused there.
        for w in writes {
            if let Err(e) = self.silent_as(w, true).await {
                log::warn!("SQL Server session: recording a database's name failed: {}", e.message);
            }
        }
        let rows = match read {
            Some(sql) => self.query_bound_as(sql, &[], true).await.ok().map(|(_, rows, _)| rows),
            None => Some(Vec::new()),
        };
        if let Some(main) = main {
            if let Some(side) = std::mem::replace(&mut self.bridge, main) {
                side.terminate().await;
            }
        }
        rows
    }

    /// Databases' declared names (`Shared::database_names`), read from the
    /// default database the first time.
    async fn database_names(&mut self) -> HashMap<String, String> {
        if let Some(m) = self.shared.database_names.lock().clone() {
            return m;
        }
        let default = self.shared.catalog.default_name().to_string();
        let has = self.shared.catalog.get(&default).is_some_and(|d| d.has_table(translate::NAMES_TABLE));
        let mut map = HashMap::new();
        if has {
            let read = format!("SELECT col, shown FROM {} WHERE rel = '{DATABASES_REL}'", translate::NAMES_TABLE);
            let Some(rows) = self.on_default(&[], Some(&read)).await else {
                return map;
            };
            for row in rows {
                if let [Some(name), Some(shown)] = [row.first().cloned().flatten(), row.get(1).cloned().flatten()] {
                    map.insert(name, shown);
                }
            }
        }
        *self.shared.database_names.lock() = Some(map.clone());
        map
    }

    /// A CREATE DATABASE's spelling recorded, or a DROP's forgotten.
    async fn record_database(&mut self, name: &str, created: bool) {
        let _ = self.database_names().await;
        let key = name.to_lowercase();
        let names = translate::NAMES_TABLE;
        let writes = if created {
            vec![
                format!("CREATE TABLE IF NOT EXISTS {names} (rel text NOT NULL, col text NOT NULL, shown text NOT NULL, PRIMARY KEY (rel, col))"),
                format!(
                    "INSERT INTO {names} (rel, col, shown) VALUES ('{DATABASES_REL}', {}, {}) ON CONFLICT (rel, col) DO UPDATE SET shown = excluded.shown",
                    translate::sql_str(&key),
                    translate::sql_str(name)
                ),
            ]
        } else if self.shared.catalog.get(self.shared.catalog.default_name()).is_some_and(|d| d.has_table(names)) {
            vec![format!("DELETE FROM {names} WHERE rel = '{DATABASES_REL}' AND col = {}", translate::sql_str(&key))]
        } else {
            Vec::new()
        };
        if !writes.is_empty() {
            let _ = self.on_default(&writes, None).await;
        }
        if let Some(m) = self.shared.database_names.lock().as_mut() {
            if created {
                m.insert(key, name.to_string());
            } else {
                m.remove(&key);
            }
        }
    }

    async fn open(&mut self, database: &str) -> Result<(), TsqlError> {
        let options = self.bridge_options(database);
        match PgBridge::open(self.shared.catalog.clone(), database, options).await {
            Ok(mut b) => {
                // What this database made of the login (its own role's
                // attributes), for this front end's own checks.
                self.login = b.login.clone();
                self.wire.receiving.of(database);
                if let Some(old) = self.bridge.as_mut() {
                    b.go_on_from(old);
                }
                if let Some(old) = self.bridge.replace(b) {
                    old.terminate().await;
                }
                Ok(())
            }
            Err(OpenRefused::NoDatabase) => Err(TsqlError::new(
                911,
                format!(
                    "Database '{database}' does not exist. Make sure that the name is entered correctly."
                ),
            )),
            Err(OpenRefused::Loading) => Err(TsqlError::new(
                922,
                format!(
                    "Database '{database}' is being recovered. Waiting until recovery is finished."
                ),
            )),
            Err(OpenRefused::Denied(why)) => Err(TsqlError::new(
                916,
                format!(
                    "The server principal \"{}\" is not able to access the database \"{database}\" under the current \
                     security context: {why}",
                    self.login.user
                ),
            )),
            // Its database's or its role's connection limit.
            Err(OpenRefused::Io(e)) if e.kind() == io::ErrorKind::ResourceBusy => {
                Err(TsqlError::new(17809, format!("{TOO_MANY_CONNECTIONS} ({e})")))
            }
            Err(OpenRefused::Io(e)) => Err(TsqlError::new(50000, e.to_string())),
        }
    }

    /// The server stops before the transaction ended: what SQL Server says,
    /// at a severity that has the driver close its end too.
    async fn say_goodbye(&mut self) {
        let out = self.wire.reply();
        tds::message(out, true, 6005, 1, 20, "SHUTDOWN is in progress.", SERVER_NAME, 1);
        tds::done(out, tds::TOKEN_DONE, tds::DONE_ERROR, 0, 0);
        let _ = tokio::time::timeout(std::time::Duration::from_secs(1), self.wire.send(tds::PT_REPLY)).await;
    }

    async fn request_loop(&mut self) -> io::Result<()> {
        let mut stopping = self.shared.stopping.subscribe();
        let end = self.end.clone();
        loop {
            // A stop leaves an open transaction its time (`MsServer::drain`).
            let in_block = self.bridge.as_ref().is_some_and(|b| b.in_block());
            let close_at = if in_block { super::CLOSING_ALL } else { super::CLOSING };
            let message = tokio::select! {
                biased;
                _ = end.wait() => return Ok(()),
                m = self.wire.read() => match m {
                    Ok(m) => m,
                    Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(()),
                    Err(e) => return Err(e),
                },
                // The value is let go here: its guard must not be held while the
                // client is told.
                _ = async { let _ = stopping.wait_for(|s| *s >= close_at).await; } => {
                    // Only a session cut in its transaction is told. SqlClient
                    // finds an idle connection closed and opens another without
                    // a word; with a message waiting in it, the application's
                    // next command failed instead.
                    if in_block {
                        self.say_goodbye().await;
                    }
                    return Ok(());
                }
            };
            self.last_done = None;
            if message.status & (tds::ST_RESET_CONNECTION | tds::ST_RESET_CONNECTION_SKIP_TRAN) != 0
            {
                self.reset(message.status & tds::ST_RESET_CONNECTION_SKIP_TRAN != 0)
                    .await;
                tds::env_change_bytes(self.wire.reply(), 18, &[], &[]);
            }
            match message.kind {
                // Read off unseen, for want of memory: the statement fails,
                // and the session and its transaction go on.
                kind if let Some(why) = message.refused => {
                    self.in_rpc = false;
                    if kind == tds::PT_BULK {
                        self.bulk_target = None;
                    }
                    self.error_token(&TsqlError::new(701, why));
                    self.statement_done(tds::DONE_ERROR, 0, 0);
                    self.final_done();
                }
                tds::PT_SQL_BATCH => self.sql_batch(&message).await?,
                tds::PT_RPC => self.rpc(&message).await?,
                tds::PT_TM => self.transaction_manager(&message).await?,
                tds::PT_ATTENTION => {
                    tds::done(self.wire.reply(), tds::TOKEN_DONE, tds::DONE_ATTN, 0, 0);
                    self.wire.send(tds::PT_REPLY).await?;
                    continue;
                }
                tds::PT_BULK => {
                    self.in_rpc = false;
                    let loaded = if self.holds_back() {
                        Err(TsqlError::unsupported("a bulk load under SET SHOWPLAN, NOEXEC or PARSEONLY"))
                    } else {
                        self.bulk_load(&message).await
                    };
                    match loaded {
                        Ok(n) => {
                            self.rowcount = n as i64;
                            self.statement_done(tds::DONE_COUNT, 0, n);
                        }
                        Err(e) => {
                            self.error_token(&e);
                            self.statement_done(tds::DONE_ERROR, 0, 0);
                        }
                    }
                    self.final_done();
                }
                tds::PT_SSPI => return Ok(()),
                other => {
                    self.error_token(&TsqlError::new(
                        50000,
                        format!("Unsupported TDS message type {other:#04x}"),
                    ));
                    self.final_done();
                }
            }
            // A transaction's application locks go with it.
            if self.trancount == 0 && !self.in_user_block() {
                super::applock::release_all(self.conn_id, Some(super::applock::Owner::Transaction));
            }
            self.tell_session_state(message.status & (tds::ST_RESET_CONNECTION | tds::ST_RESET_CONNECTION_SKIP_TRAN) != 0);
            if self.wire.reply_len() > 64 * 1024 {
                self.limit_writes();
            }
            self.wire.send(tds::PT_REPLY).await?;
            // An attention sent while the request ran is answered after it.
            if self.wire.attention_buffered() {
                let _ = self.wire.read().await?;
                tds::done(self.wire.reply(), tds::TOKEN_DONE, tds::DONE_ATTN, 0, 0);
                self.wire.send(tds::PT_REPLY).await?;
            }
        }
    }

    async fn reset(&mut self, keep_transaction: bool) {
        if !keep_transaction && self.bridge().in_block() {
            let _ = self.silent("ROLLBACK").await;
            self.trancount = 0;
            self.descriptor = 0;
            self.savepoints.clear();
        }
        self.vars.clear();
        self.cursors.clear();
        self.server_cursors.clear();
        self.context_info = None;
        self.fetch_status = -1;
        self.drop_temps().await;
        self.nocount = false;
        self.xact_abort = false;
        self.implicit_transactions = false;
        self.fmtonly = false;
        self.plan = plan::PlanMode::Off;
        self.noexec = false;
        self.parseonly = false;
        self.rowcount_limit = None;
        self.bulk_target = None;
        self.prepared.clear();
        self.last_identity = None;
        self.rowcount = 0;
        self.last_error = None;
        self.error_number = 0;
        if !self.bridge().in_block() {
            let done = self.silent("RESET ALL").await.is_ok();
            self.bridge().settings_reset(done, "tds");
            let _ = self.bridge().tell_the_cluster().await;
            let login_db = resolve_database(&self.shared, &self.login_shown);
            let old = self.bridge().database_name.clone();
            if old != login_db && self.shared.catalog.get(&login_db).is_some() {
                self.prepared.clear();
                if self.open(&login_db).await.is_ok() {
                    let shown = self.login_shown.clone();
                    tds::env_change_text(self.wire.reply(), 1, &shown, &old);
                }
            }
        }
    }

    fn error_token(&mut self, e: &TsqlError) {
        // A client that sent an attention is answered by its
        // acknowledgement, as SQL Server answers it, not by an error.
        if self.wire.attention_buffered() && self.bridge.as_ref().is_some_and(|b| b.was_stopped()) {
            self.last_error = Some(e.clone());
            self.error_number = e.number;
            return;
        }
        // Whatever failed because the connection was ended says so.
        let ended;
        let e = if self.end.is_ended() && e.number != 596 {
            ended = TsqlError {
                line: e.line,
                ..error_from_engine(&PgNotice {
                    code: "57P01".into(),
                    message: crate::pgwire::proxied::ENDED.into(),
                    ..Default::default()
                })
            };
            &ended
        } else {
            e
        };
        tds::message(
            self.wire.reply(),
            true,
            e.number,
            e.state,
            e.class,
            &e.message,
            SERVER_NAME,
            e.line.max(1),
        );
        // As the PostgreSQL front end logs a failed statement: the T-SQL
        // text with it, so an application's failure can be found.
        if e.class >= 16 {
            log::error!("SQL Server statement failed ({}): {}", e.message, self.current_text);
        }
        self.last_error = Some(e.clone());
        self.error_number = e.number;
        // SQL Server follows a statement's key, foreign key, NULL and
        // truncation errors with this message.
        if matches!(e.number, 515 | 547 | 2601 | 2627 | 2628 | 8152) {
            self.info_token(3621, "The statement has been terminated.");
        }
    }

    fn info_token(&mut self, number: i32, text: &str) {
        tds::message(self.wire.reply(), false, number, 1, 0, text, SERVER_NAME, 1);
    }

    /// The DONE (or DONEINPROC) after a statement.
    fn statement_done(&mut self, status: u16, command: u16, rows: u64) {
        let token = if self.in_rpc {
            tds::TOKEN_DONEINPROC
        } else {
            tds::TOKEN_DONE
        };
        let mut status = status | tds::DONE_MORE;
        if self.trancount > 0 {
            status |= tds::DONE_INXACT;
        }
        let at = self.wire.mark() + 1;
        tds::done(self.wire.reply(), token, status, command, rows);
        self.last_done = Some(at);
    }

    /// Session recovery: tells a client that asked for it what a new
    /// connection would need to carry this session on, and whether one could.
    ///
    /// SqlClient keeps a pool, and after a server restart every connection
    /// in it is dead. It finds that out before a command only for a server
    /// that acknowledged session recovery, and then reconnects by itself;
    /// otherwise the command fails (error 0, class 20) and the application
    /// has to clear the pool. What a new connection can be given is the
    /// database (the client knows it) and the SET options kept here; a
    /// transaction, a `#table`, a cursor or a session application lock
    /// cannot, and while one exists the session is told to be unrecoverable,
    /// so that the client reports the break instead of running the next
    /// statement without it.
    ///
    /// Sent only when it changes, after the reply's last DONE (which then
    /// says MORE) and before one more. `reset`: the request reset the
    /// connection, on which the client forgets what it was told.
    fn tell_session_state(&mut self, reset: bool) {
        if !self.recovery {
            return;
        }
        if reset {
            self.state_told = (true, 0);
        }
        if !self.made.is_empty()
            && let Some(bridge) = &self.bridge
        {
            self.made.prune(bridge);
        }
        let options = u8::from(self.nocount) | u8::from(self.xact_abort) << 1 | u8::from(self.implicit_transactions) << 2;
        let recoverable = self.trancount == 0
            && !self.bridge().in_block()
            && self.made.is_empty()
            && self.cursors.is_empty()
            && !super::applock::holds_any(self.conn_id, super::applock::Owner::Session);
        if self.state_told == (recoverable, options) || !self.wire.reopen_last_done() {
            return;
        }
        self.state_seq += 1;
        tds::session_state(self.wire.reply(), self.state_seq, recoverable, options);
        tds::done(self.wire.reply(), tds::TOKEN_DONE, 0, 0, 0);
        self.state_told = (recoverable, options);
    }

    /// Sends what is complete of the reply, to a client that reads it within
    /// the time a statement has ([`PgBridge::longest_write`]).
    async fn send_part(&mut self) -> io::Result<()> {
        self.limit_writes();
        self.wire.flush_partial(tds::PT_REPLY).await
    }

    fn limit_writes(&mut self) {
        self.wire.write_limit = self.bridge.as_ref().and_then(|b| b.longest_write());
    }

    /// Ends a batch: its last DONE loses MORE, or a final one is added.
    fn final_done(&mut self) {
        if let Some(at) = self.last_done.take() {
            if self.wire.clear_bits(at, tds::DONE_MORE as u8) {
                return;
            }
        }
        tds::done(self.wire.reply(), tds::TOKEN_DONE, 0, 0, 0);
    }

    // -----------------------------------------------------------------------
    // Running statements on the engine
    // -----------------------------------------------------------------------

    async fn silent(&mut self, sql: &str) -> Result<String, PgNotice> {
        self.silent_as(sql, false).await
    }

    /// [`Self::silent`], or with `system` this front end's own statement on
    /// its catalogue (`__rdb_routines`), announced so the session's
    /// catalogue guard lets it through (`PgBridge::system_query`). Never
    /// `system` for a client's text.
    async fn silent_as(&mut self, sql: &str, system: bool) -> Result<String, PgNotice> {
        let b = self.bridge.as_mut().expect("an open session has a bridge");
        if system {
            b.system_query(sql);
        } else {
            b.query(sql);
        }
        let mut error = None;
        let mut tag = String::new();
        loop {
            let frame = match answer(b, &mut self.wire).await {
                Ok(f) => f,
                // The session ended after its error, which says why.
                Err(_) if error.is_some() => break,
                Err(e) => {
                    return Err(PgNotice { code: "08006".into(), message: e.to_string(), ..Default::default() });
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

    /// A query whose rows are the session's (a condition, a variable).
    async fn fetch(
        &mut self,
        sql: &str,
        params: &[(i16, Option<Vec<u8>>, u32)],
    ) -> Result<(Vec<u32>, Vec<Vec<Option<String>>>), PgNotice> {
        let (fields, rows) = self.fetch_fields(sql, params).await?;
        Ok((fields.iter().map(|f| f.type_oid).collect(), rows))
    }

    /// [`Session::fetch`], with the columns' names and types.
    async fn fetch_fields(
        &mut self,
        sql: &str,
        params: &[(i16, Option<Vec<u8>>, u32)],
    ) -> Result<(Vec<PgField>, Vec<Vec<Option<String>>>), PgNotice> {
        self.query_bound(sql, params).await.map(|(f, r, _)| (f, r))
    }

    /// One statement's columns, rows and command tag.
    async fn query_bound(
        &mut self,
        sql: &str,
        params: &[(i16, Option<Vec<u8>>, u32)],
    ) -> Result<(Vec<PgField>, Vec<Vec<Option<String>>>, String), PgNotice> {
        self.query_bound_as(sql, params, false).await
    }

    /// [`Self::query_bound`]; with `system`, as [`Self::silent_as`] says,
    /// and with no parameters (the announcement covers a simple query).
    async fn query_bound_as(
        &mut self,
        sql: &str,
        params: &[(i16, Option<Vec<u8>>, u32)],
        system: bool,
    ) -> Result<(Vec<PgField>, Vec<Vec<Option<String>>>, String), PgNotice> {
        if !system {
            self.limit_recursion().await?;
        }
        let b = self.bridge.as_mut().expect("an open session has a bridge");
        if system {
            debug_assert!(params.is_empty(), "a catalogue statement carries its values as literals");
            b.system_query(sql);
        } else if params.is_empty() {
            b.query(sql);
        } else {
            let oids: Vec<u32> = params.iter().map(|p| p.2).collect();
            b.parse("", sql, &oids);
            let refs: Vec<(i16, Option<&[u8]>)> =
                params.iter().map(|(f, v, _)| (*f, v.as_deref())).collect();
            b.bind("", "", &refs, &[0]);
            b.describe(b'P', "");
            b.execute("", 0);
            b.sync();
        }
        let mut error = None;
        let mut fields = Vec::new();
        let mut rows = Vec::new();
        let mut kept = crate::pgwire::proxied::KeptRows::default();
        let mut tag = String::new();
        loop {
            let frame = match answer(b, &mut self.wire).await {
                Ok(f) => f,
                // The session ended after its error, which says why.
                Err(_) if error.is_some() => break,
                Err(e) => {
                    return Err(PgNotice { code: "08006".into(), message: e.to_string(), ..Default::default() });
                }
            };
            match frame.tag {
                b'E' if error.is_none() => error = Some(PgNotice::parse(frame.body)),
                b'T' => fields = parse_row_description(frame.body).unwrap_or_default(),
                b'C' => {
                    tag =
                        String::from_utf8_lossy(frame.body.strip_suffix(&[0]).unwrap_or(frame.body))
                            .into_owned()
                }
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
            None => Ok((fields, rows, tag)),
        }
    }

    /// Whether `tokens` read a variable declared wider than an int, or one of
    /// the session's own numbers that is. Each is written in as a bare
    /// number, which the engine reads as an int when it is small: beside it
    /// the whole-number parameters are bigints, or `@big * @p` overflowed as
    /// an int, and its column's type went by the variable's value.
    fn reads_wider(&self, tokens: &[Token], params: &ParamCtx) -> bool {
        tokens.iter().any(|t| match &t.tok {
            Tok::UserVar(name) => {
                !params.decls.iter().any(|d| d.0 == *name) && self.vars.get(name).is_some_and(|v| wider_than_int(&v.declared))
            }
            Tok::SysVar(name) => name.eq_ignore_ascii_case("identity"),
            Tok::Word(w) => ["ROWCOUNT_BIG", "SCOPE_IDENTITY", "IDENT_CURRENT"].iter().any(|f| w.eq_ignore_ascii_case(f)),
            _ => false,
        })
    }

    /// The types `params` are parsed with: a value whose parameter was
    /// declared a number (`@p int`, `@p decimal(9,2)`) as one
    /// ([`number_oid`]). Untyped, `@P2 < @P3` bound to -7 and -9
    /// compared the two as text and answered true. A value that does not
    /// read as a number, and every other parameter, stays as declared.
    ///
    /// A NULL has its type in a plain read, whose column is then the same
    /// whatever a prepared statement is run with; what a write stores takes
    /// a NULL of any type, and one of a type could be refused there.
    fn declared_oids(&self, sql: &str, params: &[(i16, Option<Vec<u8>>, u32)]) -> Vec<u32> {
        let whole = |k: usize| self.bound_wholes.get(k).and_then(Option::as_ref);
        let nulls = params.iter().enumerate().any(|(k, p)| p.1.is_none() && whole(k).is_some()) && is_plain_select(sql);
        params
            .iter()
            .enumerate()
            .map(|(k, (format, value, oid))| {
                let number = self.bound_numbers.get(k).copied().unwrap_or(false);
                if !number || *oid != 0 || *format != 0 {
                    return *oid;
                }
                match value.as_deref().map(std::str::from_utf8) {
                    Some(Err(_)) => 0,
                    Some(Ok(t)) => number_oid(Some(t), whole(k), nulls),
                    None => number_oid(None, whole(k), nulls),
                }
            })
            .collect()
    }

    /// One statement on the engine, its rows streamed to the client.
    async fn exchange(
        &mut self,
        sql: &str,
        params: &[(i16, Option<Vec<u8>>, u32)],
        capture: bool,
        extra: Option<&(String, Vec<String>)>,
    ) -> io::Result<Outcome> {
        let oids = self.declared_oids(sql, params);
        if let Err(refused) = self.limit_recursion().await {
            return Ok(Outcome::Failed(refused, false));
        }
        {
            let b = self.bridge.as_mut().unwrap();
            if params.is_empty() {
                b.query(sql);
            } else {
                b.parse("", sql, &oids);
                let refs: Vec<(i16, Option<&[u8]>)> =
                    params.iter().map(|(f, v, _)| (*f, v.as_deref())).collect();
                b.bind("", "", &refs, &[0]);
                b.describe(b'P', "");
                b.execute("", 0);
                b.sync();
            }
        }
        let mut columns: Option<Vec<Column>> = None;
        // A bound SELECT whose rows came with no description: run again
        // with its values written in (`inline_params`), as nothing has
        // reached the client yet.
        let mut undescribed = false;
        // Numeric columns with no declared scale: rows held until their
        // scale is known: the most digits before and after the point that
        // any value of each such column has.
        let mut held: Option<HeldWire> = None;
        let mut not_kept: Option<String> = None;
        let mut shapes: Vec<Option<(usize, usize)>> = Vec::new();
        let mut count = 0u64;
        let mut identity: Option<i64> = None;
        let mut error: Option<PgNotice> = None;
        let mut tag = String::new();
        let mut encode_error: Option<String> = None;
        let retyped = params.iter().map(|p| p.2).ne(oids.iter().copied());
        let mut parsed = false;
        let target = self.bridge.as_ref().map_or((0, 0), |b| (b.pid, b.key));
        // The session ended after its error: nothing runs in it again.
        let mut ended = false;
        loop {
            let b = self.bridge.as_mut().unwrap();
            let frame = match answer(b, &mut self.wire).await {
                Err(_) if error.is_some() => {
                    ended = true;
                    break;
                }
                read => read?,
            };
            match frame.tag {
                b'1' => parsed = true,
                b'T' => {
                    let fields = parse_row_description(frame.body)?;
                    let mut unknown = false;
                    let cols: Vec<Column> = fields
                        .iter()
                        .map(|f| {
                            // A time read with its 100 ns digit, as text;
                            // a COUNT(DISTINCT …) as SQL Server's int.
                            // And the catalogue's small integers in their
                            // width.
                            let tick = matches!(f.type_oid, 25 | 20 | 23)
                                .then(|| {
                                    self.ticks
                                        .iter()
                                        .find(|(n, t)| *n == f.name && tick_carrier(t) == f.type_oid)
                                        .map(|(_, t)| *t)
                                })
                                .flatten();
                            let ty = match tick {
                                Some("int") => Some(tds::ColType::Int(4)),
                                Some("tinyint") => Some(tds::ColType::Int(1)),
                                Some("smallint") => Some(tds::ColType::Int(2)),
                                Some("datetimeoffset") => Some(tds::ColType::DateTimeOffset),
                                Some("time") => Some(tds::ColType::Time),
                                Some(_) => Some(tds::ColType::DateTime2),
                                None if f.type_oid == 17 => match self.binary_lengths.iter().find(|(n, _)| *n == f.name) {
                                    Some((_, ty)) => Some(ty.clone()),
                                    None => tds::column_type(f.type_oid, f.type_modifier),
                                },
                                None => tds::column_type(f.type_oid, f.type_modifier),
                            };
                            if ty.is_none() {
                                unknown = true;
                            }
                            Column {
                                // SQL Server leaves an unaliased expression
                                // unnamed.
                                name: if f.name.starts_with("?column?") {
                                    String::new()
                                } else if f.table_oid != 0 && !self.aliases.iter().any(|a| *a == f.name) {
                                    // A table's column read as it is (`SELECT *`, an
                                    // unaliased column): its declared spelling. Never
                                    // an alias, which is the client's own.
                                    self.names.column_shown(&f.name, f.table_oid)
                                } else {
                                    f.name.clone()
                                },
                                ty: ty.unwrap_or(ColType::Decimal {
                                    precision: 38,
                                    scale: 0,
                                }),
                                oid: f.type_oid,
                                identity: false,
                            }
                        })
                        .collect();
                    let mut cols = cols;
                    if let Some((name, _)) = extra {
                        cols.push(Column {
                            name: name.clone(),
                            ty: ColType::Int(4),
                            oid: 23,
                            identity: false,
                        });
                    }
                    if !capture {
                        if unknown {
                            held = Some(HeldWire::new(&b.database));
                            let unscaled = ColType::Decimal { precision: 38, scale: 0 };
                            shapes = cols.iter().map(|c| (c.oid == 1700 && c.ty == unscaled).then_some((1, 0))).collect();
                        } else {
                            tds::col_metadata(self.wire.reply(), &cols);
                        }
                    }
                    columns = Some(cols);
                }
                b'D' if columns.is_none() && !capture && !params.is_empty() => {
                    undescribed = true;
                }
                // Past SET ROWCOUNT, or for a client that cancelled.
                b'D' if !capture && (self.wire.attention_buffered() || self.row_limit.is_some_and(|l| count >= l)) => {}
                b'D' => {
                    let cells = data_row_cells(frame.body)?;
                    count += 1;
                    if capture {
                        if let Some(Some(v)) = cells.first() {
                            identity = std::str::from_utf8(v).ok().and_then(|s| s.parse().ok());
                        }
                        continue;
                    }
                    let extra_value: Option<Vec<u8>> = extra
                        .and_then(|(_, values)| values.get(count as usize - 1))
                        .map(|v| v.as_bytes().to_vec());
                    if let Some(rows) = held.as_mut() {
                        for (shape, cell) in shapes.iter_mut().zip(&cells) {
                            if let (Some((int, frac)), Some(v)) = (shape, cell) {
                                let (i, f) = tds::decimal_shape(&String::from_utf8_lossy(v));
                                *int = (*int).max(i);
                                *frac = (*frac).max(f);
                            }
                        }
                        if not_kept.is_none() {
                            not_kept = rows.push_row(frame.body).err();
                        }
                        continue;
                    }
                    if encode_error.is_some() {
                        continue;
                    }
                    let cols = columns.as_deref().unwrap_or(&[]);
                    let at = self.wire.reply_len();
                    let mut frame = self.wire.frame();
                    let out = self.wire.reply();
                    out.push(0xd1);
                    let mut all: Vec<Option<&[u8]>> = cells.iter().copied().collect();
                    if extra.is_some() {
                        all.push(extra_value.as_deref());
                    }
                    for (k, cell) in all.iter().enumerate() {
                        let ty = cols
                            .get(k)
                            .map(|c| c.ty.clone())
                            .unwrap_or(ColType::NVarChar(None));
                        if let Err(e) = tds::put_value(out, &ty, *cell, &mut frame) {
                            out.truncate(at);
                            encode_error = Some(e);
                            break;
                        }
                    }
                    // (A row taken back out asked nothing of the packets.)
                    if encode_error.is_none() {
                        self.wire.commit(frame);
                    }
                    if self.wire.reply_len() > 64 * 1024 {
                        drop(cells);
                        self.send_part().await?;
                        // Rows that never keep us waiting leave no other
                        // moment to hear a cancel.
                        if asks_to_stop(&mut self.wire).await {
                            crate::pgwire::proxied::cancel(target.0, target.1);
                        }
                    }
                }
                b'C' => {
                    tag =
                        String::from_utf8_lossy(frame.body.strip_suffix(&[0]).unwrap_or(frame.body))
                            .into_owned()
                }
                b'E' if error.is_none() => error = Some(PgNotice::parse(frame.body)),
                // `DROP … IF EXISTS` of nothing: SQL Server says nothing.
                b'N' if PgNotice::parse(frame.body).message.ends_with("does not exist, skipping") => {}
                b'N' => {
                    let n = PgNotice::parse(frame.body);
                    self.info_token(0, &n.message);
                }
                b'Z' => break,
                _ => {}
            }
        }
        // (Not once it was stopped: nothing more of it runs.)
        let stopped = self.wire.attention_buffered() || self.bridge.as_ref().is_some_and(|b| b.was_stopped());
        if retyped && !parsed && error.is_some() && !stopped && !ended {
            // The numbers' types refused at Parse: nothing ran, and the
            // statement runs with its values untyped, as before.
            let numbers = std::mem::take(&mut self.bound_numbers);
            let r = Box::pin(self.exchange(sql, params, capture, extra)).await;
            self.bound_numbers = numbers;
            return r;
        }
        if undescribed && error.is_none() {
            // The engine described the bound statement as rowless and then
            // returned rows: a client given rows with no COLMETADATA loses
            // the connection. The same statement as text is described, so
            // it runs again that way, once nothing it does can differ:
            // a plain read, no volatile call. Logged, as each such shape is
            // a describe gap to close.
            let rerun = is_plain_select(sql) && !calls_volatile(sql);
            let shown = crate::core::redact::in_database(&self.bridge.as_ref().unwrap().database_name, || {
                crate::core::redact::for_log(sql)
            });
            if let Some(text) = rerun.then(|| inline_params(sql, params, &self.bound_numbers)).flatten() {
                log::warn!("SQL Server session: a bound SELECT was described as rowless and runs again with its values inlined: {}", shown);
                return Box::pin(self.exchange(&text, &[], capture, extra)).await;
            }
            log::warn!("SQL Server session: a bound statement was described as rowless and returned rows: {}", shown);
            return Ok(Outcome::Failed(
                PgNotice {
                    code: "0A000".into(),
                    message: "this statement's result columns could not be described with its parameters bound; \
                              it is not supported yet with parameters"
                        .into(),
                    ..Default::default()
                },
                false,
            ));
        }
        if let (Some(mut rows), Some(cols)) = (held, columns.as_mut()) {
            // The scale of each undeclared numeric: the most any value has.
            for (c, shape) in cols.iter_mut().zip(&shapes) {
                if let Some((int, frac)) = *shape {
                    let frac = frac.min(38 - int.min(38));
                    c.ty = ColType::Decimal {
                        precision: (int + frac).clamp(1, 38) as u8,
                        scale: frac as u8,
                    };
                }
            }
            tds::col_metadata(self.wire.reply(), cols);
            let mut n = 0usize;
            while not_kept.is_none() && !self.wire.attention_buffered() {
                let row = match rows.next() {
                    Ok(Some(row)) => row,
                    Ok(None) => break,
                    Err(e) => {
                        not_kept = Some(e);
                        break;
                    }
                };
                let mut r = data_row_cells(&row[5..])?;
                if let Some((_, values)) = extra {
                    r.push(values.get(n).map(|v| v.as_bytes()));
                }
                n += 1;
                let mut frame = self.wire.frame();
                let out = self.wire.reply();
                let at = out.len();
                out.push(0xd1);
                for (k, cell) in r.iter().enumerate() {
                    let ty = cols
                        .get(k)
                        .map(|c| c.ty.clone())
                        .unwrap_or(ColType::NVarChar(None));
                    if let Err(e) = tds::put_value(out, &ty, *cell, &mut frame) {
                        out.truncate(at);
                        encode_error = Some(e);
                        break;
                    }
                }
                if encode_error.is_some() {
                    break;
                }
                self.wire.commit(frame);
                if self.wire.reply_len() > 64 * 1024 {
                    self.send_part().await?;
                    // (Its attention, or its leaving: the rest is not sent.)
                    if asks_to_stop(&mut self.wire).await {
                        break;
                    }
                }
            }
        }
        let started = columns.is_some() && !capture;
        if let Some(e) = error {
            return Ok(Outcome::Failed(e, started));
        }
        if let Some(e) = not_kept {
            return Ok(Outcome::Failed(
                PgNotice {
                    code: "53200".into(),
                    message: e,
                    ..Default::default()
                },
                started,
            ));
        }
        if let Some(e) = encode_error {
            return Ok(Outcome::Failed(
                PgNotice {
                    code: "22003".into(),
                    message: e,
                    ..Default::default()
                },
                started,
            ));
        }
        if columns.is_some() && !capture {
            return Ok(Outcome::Rows { count });
        }
        Ok(Outcome::Done { tag, identity })
    }

    /// Tells the client of a transaction that began or ended in the engine.
    /// Whether the client has a transaction open: the engine's block, unless
    /// it is the batch's own (`BatchUnit::Transaction`).
    fn in_user_block(&self) -> bool {
        self.bridge.as_ref().is_some_and(|b| b.in_block()) && self.batch != Some(BatchUnit::Transaction)
    }

    fn sync_transaction(&mut self, committed: bool) {
        let open = self.in_user_block();
        if open && self.descriptor == 0 {
            self.descriptor = self.next_descriptor;
            self.next_descriptor += 1;
            let d = self.descriptor.to_le_bytes();
            tds::env_change_bytes(self.wire.reply(), 8, &d, &[]);
        } else if !open && self.descriptor != 0 {
            let d = self.descriptor.to_le_bytes();
            tds::env_change_bytes(self.wire.reply(), if committed { 9 } else { 10 }, &[], &d);
            self.descriptor = 0;
            self.trancount = 0;
            self.savepoints.clear();
        }
    }

    async fn begin(&mut self, isolation: Option<&str>) -> Result<(), TsqlError> {
        // BEGIN TRANSACTION in a batch run as its own transaction: the
        // client's transaction from here, holding what the batch did so far.
        if self.trancount == 0 {
            let adopt = self.batch == Some(BatchUnit::Transaction) && self.bridge().in_block();
            // Either way the batch's unit is over: a fresh block holds no
            // batch savepoint.
            self.batch = None;
            if !adopt {
                let sql = match isolation {
                    Some(level) => format!("BEGIN ISOLATION LEVEL {level}"),
                    None => "BEGIN".into(),
                };
                self.silent(&sql).await.map_err(|e| self.engine_error(&e))?;
            }
        }
        self.trancount += 1;
        self.sync_transaction(true);
        Ok(())
    }

    async fn commit(&mut self) -> Result<(), TsqlError> {
        if self.trancount == 0 {
            return Err(TsqlError::new(
                3902,
                "The COMMIT TRANSACTION request has no corresponding BEGIN TRANSACTION.",
            ));
        }
        self.trancount -= 1;
        if self.trancount == 0 {
            self.batch = None;
            let tag = self
                .silent("COMMIT")
                .await
                .map_err(|e| self.engine_error(&e));
            let rolled_back = matches!(&tag, Ok(t) if t == "ROLLBACK");
            self.sync_transaction(!rolled_back);
            tag?;
            if rolled_back {
                return Err(TsqlError::new(
                    3998,
                    "The transaction was rolled back instead of committed: a statement in it had failed.",
                ));
            }
        }
        Ok(())
    }

    async fn rollback(&mut self, name: Option<&str>) -> Result<(), TsqlError> {
        if let Some(n) = name {
            let lower = n.to_lowercase();
            if let Some(pos) = self.savepoints.iter().rposition(|s| *s == lower) {
                self.savepoints.truncate(pos + 1);
                // A savepoint from before the batch takes the batch's own.
                self.batch = None;
                self.silent(&format!("ROLLBACK TO SAVEPOINT {}", ident_sql(&lower)))
                    .await
                    .map_err(|e| self.engine_error(&e))?;
                return Ok(());
            }
        }
        if self.trancount == 0 && !self.in_user_block() {
            return Err(TsqlError::new(
                3903,
                "The ROLLBACK TRANSACTION request has no corresponding BEGIN TRANSACTION.",
            ));
        }
        self.batch = None;
        let r = self
            .silent("ROLLBACK")
            .await
            .map_err(|e| self.engine_error(&e));
        self.trancount = 0;
        self.sync_transaction(false);
        r.map(|_| ())
    }

    /// Whether a SET option keeps statements from running (SHOWPLAN,
    /// NOEXEC, PARSEONLY).
    fn holds_back(&self) -> bool {
        self.noexec || self.parseonly || self.plan != plan::PlanMode::Off
    }

    /// Runs a translated statement and answers for it. `Err` is the
    /// statement's error, not yet written.
    ///
    /// Under SET ROWCOUNT a write runs in a transaction, its own when none
    /// is open: one that touches more rows than the limit is undone.
    async fn forward(
        &mut self,
        forward: Forward,
        params: Option<&ParamCtx>,
    ) -> io::Result<Result<(), TsqlError>> {
        if self.rowcount_limit.is_none() {
            return self.forward_whole(forward, params).await;
        }
        if forward.kind == Kind::Query {
            self.row_limit = self.rowcount_limit;
        }
        let own = matches!(forward.kind, Kind::Write | Kind::Insert { .. })
            && self.batch.is_none()
            && self.bridge().status == b'I'
            && !(self.implicit_transactions && self.trancount == 0);
        if own {
            if let Err(e) = self.silent("BEGIN").await {
                return Ok(Err(self.engine_error(&e)));
            }
            self.batch = Some(BatchUnit::Transaction);
        }
        let r = Box::pin(self.forward_whole(forward, params)).await;
        self.row_limit = None;
        if own {
            let compile = std::mem::replace(&mut self.batch_compile_error, false);
            self.end_batch_unit().await;
            self.batch_compile_error = compile;
        }
        r
    }

    async fn forward_whole(
        &mut self,
        forward: Forward,
        params: Option<&ParamCtx>,
    ) -> io::Result<Result<(), TsqlError>> {
        let write_limit = self
            .rowcount_limit
            .filter(|_| matches!(forward.kind, Kind::Write | Kind::Insert { .. }) || self.row_limit.is_none() && forward.kind != Kind::Ddl);
        let ddl = forward.kind == Kind::Ddl;
        if ddl {
            self.names.dirty = true;
        }
        if self.bridge().status == b'E' {
            log::warn!("SQL Server session: a failed transaction was found open; rolling it back");
            self.batch = None;
            let _ = self.silent("ROLLBACK").await;
            self.sync_transaction(false);
        }
        if self.implicit_transactions && self.trancount == 0 && !self.bridge().in_block() {
            if let Err(e) = self.begin(None).await {
                return Ok(Err(e));
            }
        }
        if !forward.system.is_empty() && self.bridge().in_block() {
            self.make_names_table().await;
        }
        let guarded = self.bridge().in_block() && (!self.xact_abort || write_limit.is_some());
        if guarded {
            if let Err(e) = self
                .silent(&format!("SAVEPOINT {STATEMENT_SAVEPOINT}"))
                .await
            {
                return Ok(Err(self.engine_error(&e)));
            }
        }
        let bound: Vec<(i16, Option<Vec<u8>>, u32)> = match params {
            Some(p) => p
                .used
                .lock()
                .iter()
                .map(|&k| {
                    let oid = p.decls[k].2;
                    match p.values.get(k).cloned().unwrap_or(ParamValue::Null) {
                        ParamValue::Null => (0, None, oid),
                        ParamValue::Text(t) => {
                            (0, Some(t.into_bytes()), if oid == 17 { 0 } else { untyped_time(oid) })
                        }
                        ParamValue::Bytes(b) => (1, Some(b), 17),
                    }
                })
                .collect(),
            None => Vec::new(),
        };
        self.bound_numbers = match params {
            Some(p) => p.used.lock().iter().map(|&k| p.decls[k].3).collect(),
            None => Vec::new(),
        };
        self.bound_wholes = match params {
            Some(p) => {
                let wider = self.beside_wider;
                p.used.lock().iter().map(|&k| whole_type(&p.decls[k].5).map(|w| if wider { BIGINT } else { w })).collect()
            }
            None => Vec::new(),
        };
        let capture = matches!(forward.kind, Kind::Insert { identity: Some(_), .. });
        let mut last = None;
        let mut affected = 0u64;
        self.aliases = forward.aliases.clone();
        self.ticks = forward.ticks.clone();
        self.binary_lengths = forward.binary_lengths.clone();
        // The statement's verb, as SQL Server's messages name it: behind
        // its CTEs.
        let last_sql = forward.statements.iter().rev().find(|s| !s.is_empty()).map_or("", |s| s.as_str());
        let behind = match crate::core::rql::cte::split_with(last_sql) {
            Ok(Some((_, rest))) => Some(rest),
            _ => None,
        };
        self.verb = behind
            .as_deref()
            .unwrap_or(last_sql)
            .split_whitespace()
            .next()
            .and_then(|w| ["INSERT", "UPDATE", "DELETE", "MERGE"].into_iter().find(|v| w.eq_ignore_ascii_case(v)))
            .unwrap_or("INSERT");
        // A write to a CTE is held to the rows as it chose them, and one that
        // another session changed is a conflict. The engine runs it again
        // outside a block only; in one it is undone to its savepoint and
        // run again here, where SQL Server would have waited for the row.
        let again = guarded
            && forward.statements.len() == 1
            && behind.is_some()
            && last_sql.contains(&format!(" AS {} ", crate::core::rql::executor::CHOSEN_BEFORE));
        let mut replays = if again { CTE_WRITE_REPLAYS } else { 0 };
        self.creating = forward.statements.iter().find_map(|s| created_table(s));
        for sql in forward.statements.iter().filter(|s| !s.is_empty()) {
            let outcome = loop {
                let outcome = self
                    .exchange(sql, &bound, capture, forward.extra_column.as_ref())
                    .await;
                let conflict = matches!(&outcome, Ok(Outcome::Failed(n, false)) if n.code == "40001");
                if !conflict || replays == 0 {
                    break outcome;
                }
                replays -= 1;
                if self.silent(&format!("ROLLBACK TO SAVEPOINT {STATEMENT_SAVEPOINT}")).await.is_err() {
                    break outcome;
                }
            };
            let outcome = match outcome {
                Ok(o) => o,
                Err(e) => {
                    self.aliases.clear();
                    self.ticks.clear();
                    self.binary_lengths.clear();
                    return Err(e);
                }
            };
            let failed = matches!(outcome, Outcome::Failed(..));
            if let Outcome::Done { tag, .. } = &outcome {
                affected += tag_count(tag).unwrap_or(0);
            }
            last = Some(outcome);
            if failed {
                break;
            }
        }
        self.aliases.clear();
        self.ticks.clear();
        self.binary_lengths.clear();
        // More rows written than SET ROWCOUNT allows: undone, where SQL
        // Server writes that many and leaves the rest.
        if let Some(limit) = write_limit {
            let (written, started) = match &last {
                Some(Outcome::Rows { count }) => (*count, true),
                Some(Outcome::Done { .. }) => (affected, false),
                _ => (0, false),
            };
            if written > limit {
                last = Some(Outcome::Failed(
                    PgNotice {
                        code: "0A000".into(),
                        message: format!(
                            "a write of {written} rows under SET ROWCOUNT {limit} is not supported (use TOP); nothing was written"
                        ),
                        ..Default::default()
                    },
                    started,
                ));
            }
        }
        // The DDL's record in this front end's catalogue (its declared
        // names), once the DDL has run: the front end's own statements,
        // past the session's catalogue guard.
        if !forward.system.is_empty() && !matches!(last, Some(Outcome::Failed(..))) {
            for sql in &forward.system {
                if self.names_table_is_made(sql) {
                    continue;
                }
                if let Err(notice) = self.silent_as(sql, true).await {
                    // Without the engine's text beside it a view shows the
                    // engine's own: no reason to fail its CREATE VIEW.
                    if sql.contains(translate::STORED_MARK) && !self.bridge().in_block() {
                        log::warn!("SQL Server session: a view's definition was not recorded: {}", notice.message);
                        continue;
                    }
                    last = Some(Outcome::Failed(notice, false));
                    break;
                }
            }
        }
        let outcome = last.unwrap_or(Outcome::Done {
            tag: String::new(),
            identity: None,
        });
        match outcome {
            Outcome::Failed(n, started) => {
                let mut e = self.engine_error(&n);
                if started {
                    // The result had begun: it is ended here, with its
                    // error, before anything else is written.
                    e.line = line_at(&self.current_text, self.statement_at);
                    if self.try_depth == 0 {
                        self.error_token(&e);
                    }
                    self.statement_done(tds::DONE_ERROR, 0xc1, 0);
                    e.state = 0;
                }
                if guarded {
                    if n.code == "40001" || n.code == "40P01" {
                        self.batch = None;
                        let _ = self.silent("ROLLBACK").await;
                    } else {
                        let _ = self
                            .silent(&format!("ROLLBACK TO SAVEPOINT {STATEMENT_SAVEPOINT}"))
                            .await;
                        let _ = self
                            .silent(&format!("RELEASE SAVEPOINT {STATEMENT_SAVEPOINT}"))
                            .await;
                    }
                } else if self.xact_abort && self.bridge().in_block() {
                    self.batch = None;
                    let _ = self.silent("ROLLBACK").await;
                }
                self.sync_transaction(false);
                self.rowcount = 0;
                Ok(Err(e))
            }
            Outcome::Rows { count } => {
                if guarded {
                    let _ = self
                        .silent(&format!("RELEASE SAVEPOINT {STATEMENT_SAVEPOINT}"))
                        .await;
                }
                self.rowcount = count as i64;
                self.sync_transaction(true);
                if self.nocount {
                    self.statement_done(0, 0xc1, 0);
                } else {
                    self.statement_done(tds::DONE_COUNT, 0xc1, count);
                }
                Ok(Ok(()))
            }
            Outcome::Done { tag, identity } => {
                if guarded {
                    let _ = self
                        .silent(&format!("RELEASE SAVEPOINT {STATEMENT_SAVEPOINT}"))
                        .await;
                }
                if let Kind::Insert { written: Some((table, column)), .. } = &forward.kind {
                    self.advance_identity(table, column).await;
                }
                if let Some((name, created)) = &forward.database {
                    self.record_database(name, *created).await;
                }
                if let Some(id) = identity {
                    self.last_identity = Some(id);
                }
                let rows = if ddl {
                    0
                } else {
                    tag_count(&tag).unwrap_or(affected)
                };
                self.rowcount = rows as i64;
                self.sync_transaction(true);
                let command = match tag.split(' ').next().unwrap_or("") {
                    "INSERT" => 0xc3,
                    "DELETE" => 0xc4,
                    "UPDATE" => 0xc5,
                    "SELECT" => 0xc1,
                    _ => 0,
                };
                let counted = !ddl && command != 0 && !self.nocount;
                self.statement_done(
                    if counted { tds::DONE_COUNT } else { 0 },
                    command,
                    if counted { rows } else { 0 },
                );
                Ok(Ok(()))
            }
        }
    }

    // -----------------------------------------------------------------------
    // Batches
    // -----------------------------------------------------------------------

    async fn sql_batch(&mut self, message: &Message) -> io::Result<()> {
        let mut r = Reader::new(&message.payload);
        if message.payload.len() >= 4 {
            let total = u32::from_le_bytes(message.payload[0..4].try_into().unwrap()) as usize;
            if total >= 4 && total <= message.payload.len() && total >= 22 {
                tds::all_headers(&mut r)?;
            }
        }
        let text = tds::utf16_text(&message.payload[r.pos..]);
        log::debug!("T-SQL batch: {text}");
        self.in_rpc = false;
        let whole = self.begin_whole();
        if whole {
            self.bridge().doing(text.as_bytes());
        }
        // A part of it: a cancel that comes meanwhile stops the batch.
        self.ensure_names().await;
        let ran = self.batch(&text, None).await;
        if whole {
            self.bridge().end_whole();
        }
        ran?;
        self.final_done();
        Ok(())
    }

    /// Runs a batch's text. Errors are written as they happen; the batch
    /// goes on after a statement-level one.
    async fn batch(&mut self, text: &str, params: Option<&ParamCtx>) -> io::Result<Flow> {
        self.current_text.clear();
        self.current_text.push_str(text);
        let room = match room_to_read(self.bridge.as_ref().map_or("", |b| b.database.name.as_str()), text).await {
            Ok(room) => room,
            Err(e) => {
                self.error_token(&e);
                self.statement_done(tds::DONE_ERROR, 0, 0);
                return Ok(Flow::Abort);
            }
        };
        let mut tokens = match self.tokens_of(text) {
            Ok(t) => t,
            Err(e) => {
                self.error_token(&e);
                self.statement_done(tds::DONE_ERROR, 0, 0);
                return Ok(Flow::Abort);
            }
        };
        drop(room);
        if let Some(held) = self.held_back(text, &mut tokens) {
            return Ok(match held {
                Ok(flow) => flow,
                Err(e) => {
                    self.error_token(&e);
                    self.statement_done(tds::DONE_ERROR, 0, 0);
                    Flow::Abort
                }
            });
        }
        self.refresh_routines_for(text).await;
        if let Some(r) = self.procedure_ddl(text, &tokens).await {
            return Ok(match r {
                Ok(()) => {
                    self.statement_done(0, 0, 0);
                    Flow::Next
                }
                Err(e) => {
                    self.error_token(&e);
                    self.statement_done(tds::DONE_ERROR, 0, 0);
                    Flow::Abort
                }
            });
        }
        let stmts = match self.statements_of(&tokens) {
            Ok(s) => s,
            Err(e) => {
                self.error_token(&e);
                self.statement_done(tds::DONE_ERROR, 0, 0);
                return Ok(Flow::Abort);
            }
        };
        let outer = (self.batch, self.batch_compile_error);
        let outer_made = std::mem::replace(&mut self.batch_made, tables_made(&tokens));
        self.batch = self.begin_batch_unit(&tokens, &stmts).await;
        self.batch_compile_error = false;
        self.scopes.push(LocalScope {
            owns_temps: params.is_some(),
            ..Default::default()
        });
        self.outermost = true;
        let r = self.run_list(text, &stmts, params).await;
        self.end_scope().await;
        let flow = match r {
            Ok(Ok(flow)) => flow,
            Ok(Err(e)) => {
                // Only past a TRY (`try_depth`): whole statements were not
                // classified, so only a plain compile error is undone.
                self.batch_compile_error |= matches!(e.number, 102 | 156 | 170 | 191 | 195 | 4121);
                self.error_token(&e);
                self.statement_done(tds::DONE_ERROR, 0, 0);
                Flow::Abort
            }
            Err(io) => {
                // The connection is gone: what the batch did goes with it,
                // never left open as a transaction the client did not begin.
                self.batch_compile_error = true;
                self.end_batch_unit().await;
                (self.batch, self.batch_compile_error) = outer;
                self.batch_made = outer_made;
                return Err(io);
            }
        };
        self.end_batch_unit().await;
        (self.batch, self.batch_compile_error) = outer;
        self.batch_made = outer_made;
        Ok(flow)
    }

    /// Begins the unit a batch runs as (`batch_transaction`), or `None` to
    /// run it statement by statement as before: one statement, nothing
    /// written, the knob off, XACT_ABORT or IMPLICIT_TRANSACTIONS on (each
    /// has its own rule), or a statement a transaction cannot hold or that
    /// manages the transaction itself.
    async fn begin_batch_unit(&mut self, tokens: &[Token], stmts: &[Stmt]) -> Option<BatchUnit> {
        if !batch_transaction() || self.xact_abort || self.implicit_transactions {
            return None;
        }
        if stmts.len() < 2 && stmts.iter().all(|s| matches!(s, Stmt::Simple(_))) {
            return None;
        }
        let has = |words: &[&str]| tokens.iter().any(|t| words.iter().any(|w| t.is_word(w)));
        const WRITES: &[&str] =
            &["INSERT", "UPDATE", "DELETE", "MERGE", "TRUNCATE", "CREATE", "ALTER", "DROP", "EXEC", "EXECUTE", "INTO"];
        // The transaction's own statements; what the engine refuses in a
        // block (a database, a USE, a partition reshape, a branch); a wait,
        // which would hold the batch's writes from other sessions; a DROP,
        // which a block defers to COMMIT, so the table would stay visible
        // to the rest of the batch (`IF OBJECT_ID(..) IS NULL` after it).
        const OUTSIDE: &[&str] = &[
            "TRAN", "TRANSACTION", "COMMIT", "ROLLBACK", "SAVE", "IMPLICIT_TRANSACTIONS", "XACT_ABORT", "USE",
            "DATABASE", "BACKUP", "RESTORE", "PARTITION", "BRANCH", "IMPORT", "WAITFOR", "DROP",
        ];
        if !has(WRITES) || has(OUTSIDE) {
            return None;
        }
        if self.bridge().in_block() {
            let depth = self.scopes.len() as u32;
            self.silent(&format!("SAVEPOINT rdb_tds_batch{depth}")).await.ok()?;
            Some(BatchUnit::Savepoint(depth))
        } else {
            self.silent("BEGIN").await.ok()?;
            Some(BatchUnit::Transaction)
        }
    }

    /// Ends the batch's unit: kept, or undone after a compile-class error.
    async fn end_batch_unit(&mut self) {
        let Some(unit) = self.batch.take() else { return };
        if !self.bridge().in_block() {
            return;
        }
        // Kept or undone whole, also when the batch was stopped.
        let _ = self.bridge().over();
        let undo = self.batch_compile_error;
        if undo {
            // DDL the batch ran is gone with it.
            self.names.dirty = true;
        }
        match unit {
            BatchUnit::Transaction if undo => {
                let _ = self.silent("ROLLBACK").await;
            }
            BatchUnit::Transaction => {
                let failed = match self.silent("COMMIT").await {
                    Ok(tag) if tag == "ROLLBACK" => Some(TsqlError::new(
                        3998,
                        "The batch's transaction was rolled back instead of committed: a statement in it had failed.",
                    )),
                    Ok(_) => None,
                    // A deferred key, a serialization failure: found at COMMIT.
                    Err(n) => Some(self.engine_error(&n)),
                };
                if let Some(e) = failed {
                    self.names.dirty = true;
                    self.error_token(&e);
                    self.statement_done(tds::DONE_ERROR, 0, 0);
                }
            }
            BatchUnit::Savepoint(depth) => {
                if undo {
                    let _ = self.silent(&format!("ROLLBACK TO SAVEPOINT rdb_tds_batch{depth}")).await;
                }
                let _ = self.silent(&format!("RELEASE SAVEPOINT rdb_tds_batch{depth}")).await;
            }
        }
    }

    fn run_list<'a>(
        &'a mut self,
        text: &'a str,
        stmts: &'a [Stmt],
        params: Option<&'a ParamCtx>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = io::Result<Result<Flow, TsqlError>>> + Send + 'a>,
    > {
        Box::pin(async move {
            let outermost = std::mem::take(&mut self.outermost);
            for s in stmts {
                if outermost {
                    self.bridge().begin_statement();
                }
                match self.run(text, s, params).await? {
                    Ok(Flow::Next) => {}
                    Ok(flow) => return Ok(Ok(flow)),
                    Err(e) => {
                        if self.try_depth > 0 {
                            return Ok(Err(e));
                        }
                        // Stopped: what ran before stays, as after an
                        // attention in SQL Server, and nothing after it runs.
                        if let Some(stop) = self.stopped() {
                            if e.state != 0 {
                                self.error_token(&stop);
                                self.statement_done(tds::DONE_ERROR, 0, 0);
                            }
                            let failed = self.bridge().status == b'E';
                            if failed || (self.xact_abort && self.bridge().in_block()) {
                                self.batch = None;
                                let _ = self.silent("ROLLBACK").await;
                                self.sync_transaction(false);
                            }
                            return Ok(Ok(Flow::Abort));
                        }
                        // State 0: written already, where it happened.
                        if e.state != 0 {
                            self.error_token(&e);
                            self.statement_done(tds::DONE_ERROR, 0, 0);
                        }
                        // The batch ends as SQL Server's would; after a
                        // compile error, what ran of it is undone
                        // (`end_batch_unit`).
                        if batch_transaction() {
                            match batch_end(&e, s, &self.batch_made) {
                                BatchEnd::Statement => {}
                                BatchEnd::Stop => return Ok(Ok(Flow::Abort)),
                                BatchEnd::Doom => {
                                    // The client's transaction goes whole,
                                    // the batch's unit with it.
                                    if self.trancount > 0 || self.in_user_block() {
                                        self.batch = None;
                                        let _ = self.silent("ROLLBACK").await;
                                        self.trancount = 0;
                                        self.sync_transaction(false);
                                    }
                                    return Ok(Ok(Flow::Abort));
                                }
                                BatchEnd::Compile => {
                                    self.batch_compile_error = true;
                                    return Ok(Ok(Flow::Abort));
                                }
                            }
                        }
                        if self.xact_abort || e.class >= 20 {
                            if self.bridge().in_block() {
                                self.batch = None;
                                let _ = self.silent("ROLLBACK").await;
                                self.sync_transaction(false);
                            }
                            return Ok(Ok(Flow::Abort));
                        }
                    }
                }
            }
            Ok(Ok(Flow::Next))
        })
    }

    fn run<'a>(
        &'a mut self,
        text: &'a str,
        stmt: &'a Stmt,
        params: Option<&'a ParamCtx>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = io::Result<Result<Flow, TsqlError>>> + Send + 'a>,
    > {
        Box::pin(async move {
            if let Err(e) = self.step().await {
                return Ok(Err(e));
            }
            // What a loop says without a row (PRINT, its row counts) adds up.
            if self.wire.reply_len() > 64 * 1024 {
                self.send_part().await?;
            }
            // Procedures that run each other add up.
            if crate::core::stack_limit::low_for_a_statement() {
                return Ok(Err(TsqlError::too_deep()));
            }
            // SET NOEXEC ON: a block is read for its SET NOEXEC OFF.
            if self.noexec && matches!(stmt, Stmt::If { .. } | Stmt::While { .. }) {
                return Ok(Ok(Flow::Next));
            }
            let first = match stmt {
                Stmt::Simple(tokens) => tokens.first(),
                Stmt::If { condition, .. } | Stmt::While { condition, .. } => condition.first(),
                Stmt::Block(_) | Stmt::Try { .. } => None,
            };
            let at = first.map(|t| t.span.0);
            if let Some(at) = at {
                self.statement_at = at;
            }
            let mut r = async { match stmt {
                Stmt::Simple(tokens) => self.simple(text, tokens, params).await,
                Stmt::Block(body) => self.run_list(text, body, params).await,
                Stmt::If {
                    condition,
                    then,
                    otherwise,
                } => {
                    let truth = match self.condition(condition, params).await {
                        Ok(t) => t,
                        Err(e) => return Ok(Err(e)),
                    };
                    if truth {
                        self.run(text, then, params).await
                    } else if let Some(o) = otherwise {
                        self.run(text, o, params).await
                    } else {
                        Ok(Ok(Flow::Next))
                    }
                }
                Stmt::While { condition, body } => {
                    let mut rounds = 0u64;
                    loop {
                        let truth = match self.condition(condition, params).await {
                            Ok(t) => t,
                            Err(e) => return Ok(Err(e)),
                        };
                        if !truth {
                            break;
                        }
                        rounds += 1;
                        if rounds > 1_000_000 {
                            return Ok(Err(TsqlError::new(
                                50000,
                                "a WHILE loop ran more than a million times; stopped",
                            )));
                        }
                        match self.run(text, body, params).await? {
                            Ok(Flow::Break) => break,
                            Ok(Flow::Next) | Ok(Flow::Continue) => {}
                            Ok(other) => return Ok(Ok(other)),
                            Err(e) => return Ok(Err(e)),
                        }
                    }
                    Ok(Ok(Flow::Next))
                }
                Stmt::Try { body, catch } => {
                    self.try_depth += 1;
                    let r = self.run_list(text, body, params).await?;
                    self.try_depth -= 1;
                    match r {
                        Ok(flow) => Ok(Ok(flow)),
                        Err(e) => {
                            // What stops the batch is no error a CATCH
                            // handles.
                            if let Some(stop) = self.stopped() {
                                return Ok(Err(stop));
                            }
                            self.last_error = Some(e.clone());
                            self.error_number = e.number;
                            self.run_list(text, catch, params).await
                        }
                    }
                }
            } }.await;
            // The line the statement starts on, the innermost that failed.
            if let (Ok(Err(e)), Some(at)) = (&mut r, at)
                && e.line == 0
            {
                e.line = line_at(text, at);
            }
            r
        })
    }

    async fn condition(
        &mut self,
        tokens: &[Token],
        params: Option<&ParamCtx>,
    ) -> Result<bool, TsqlError> {
        let bound;
        let tokens = match self.bind_names(tokens) {
            Some(b) => {
                bound = b;
                &bound[..]
            }
            None => tokens,
        };
        self.fresh_extras().await;
        if let Some(p) = params {
            p.used.lock().clear();
        }
        let sql = self.translated(tokens.to_vec(), params, |t, env| translate::condition_query(t, env))?;
        let bound = bound_values(params);
        let (_, rows) = self
            .fetch(&sql, &bound)
            .await
            .map_err(|e| self.engine_error(&e))?;
        Ok(rows
            .first()
            .and_then(|r| r.first().cloned().flatten())
            .as_deref()
            == Some("1"))
    }

    /// Evaluates an expression to a value.
    async fn evaluate(
        &mut self,
        tokens: &[Token],
        params: Option<&ParamCtx>,
    ) -> Result<Value, TsqlError> {
        let bound;
        let tokens = match self.bind_names(tokens) {
            Some(b) => {
                bound = b;
                &bound[..]
            }
            None => tokens,
        };
        match tokens {
            [t] => match &t.tok {
                Tok::Str(s) => return Ok(Value::Str(String::from_utf8_lossy(s).into_owned())),
                Tok::Num(n) => {
                    return Ok(n
                        .parse::<i64>()
                        .map(Value::Int)
                        .unwrap_or(Value::Num(n.clone())));
                }
                Tok::UserVar(name) if params.is_none() => {
                    return self.vars.get(name).map(|v| v.value.clone()).ok_or_else(|| {
                        TsqlError::new(
                            137,
                            format!("Must declare the scalar variable \"@{name}\"."),
                        )
                    });
                }
                Tok::Word(w) if w.eq_ignore_ascii_case("NULL") => return Ok(Value::Null),
                _ => {}
            },
            [m, t] if m.is_op("-") => {
                if let Tok::Num(n) = &t.tok {
                    return Ok(n
                        .parse::<i64>()
                        .map(|v| Value::Int(-v))
                        .unwrap_or(Value::Num(format!("-{n}"))));
                }
            }
            _ => {}
        }
        self.fresh_extras().await;
        if let Some(p) = params {
            p.used.lock().clear();
        }
        let sql = self.translated(tokens.to_vec(), params, |t, env| translate::value_query(t, env))?;
        let bound = bound_values(params);
        let (oids, rows) = self
            .fetch(&sql, &bound)
            .await
            .map_err(|e| self.engine_error(&e))?;
        Ok(value_of(
            oids.first().copied().unwrap_or(25),
            rows.first().and_then(|r| r.first().cloned()).flatten(),
        ))
    }

    fn assign(&mut self, name: &str, value: Value) -> Result<(), TsqlError> {
        let var = self.vars.get_mut(name).ok_or_else(|| {
            TsqlError::new(
                137,
                format!("Must declare the scalar variable \"@{name}\"."),
            )
        })?;
        var.value = match (&value, var.numeric, var.string) {
            (Value::Str(s), true, _) => s
                .trim()
                .parse::<i64>()
                .map(Value::Int)
                .unwrap_or_else(|_| Value::Num(s.trim().to_string())),
            (Value::Int(n), _, true) => Value::Str(n.to_string()),
            (Value::Num(n), _, true) => Value::Str(n.clone()),
            _ => value,
        };
        Ok(())
    }

    async fn simple(
        &mut self,
        text: &str,
        tokens: &[Token],
        params: Option<&ParamCtx>,
    ) -> io::Result<Result<Flow, TsqlError>> {
        let bound;
        let tokens = match self.bind_names(tokens) {
            Some(b) => {
                bound = b;
                &bound[..]
            }
            None => tokens,
        };
        let head = tokens.first().and_then(|t| t.upper()).unwrap_or_default();
        let next = tokens.get(1).and_then(|t| t.upper()).unwrap_or_default();
        // The write behind a WITH.
        let behind = translate::with_write::verb(tokens);
        // It may make or drop what a later statement reads of the
        // catalogue: that one reads again (`fresh_extras`).
        if self.extras_wants.any
            && matches!(
                behind.unwrap_or(&head),
                "CREATE" | "ALTER" | "DROP" | "GRANT" | "REVOKE" | "EXEC" | "EXECUTE" | "USE" | "ROLLBACK" | "INSERT" | "DELETE"
            )
        {
            // Now for the statement itself, and again after it.
            self.fresh_extras().await;
            self.extras_stale = true;
        }
        let wants = self.extras_wants;
        let made_temp = temp_table_made(tokens);
        if self.noexec {
            if head == "SET" && next == "NOEXEC" && kw(tokens, 2, "OFF") {
                self.noexec = false;
                self.statement_done(0, 0, 0);
            }
            return Ok(Ok(Flow::Next));
        }
        // SET FMTONLY ON: a query answers its columns; nothing else runs.
        if self.fmtonly
            && !matches!(
                head.as_str(),
                "SET" | "SELECT" | "DECLARE" | "IF" | "WHILE" | "BEGIN" | "EXEC" | "EXECUTE"
            )
        {
            self.statement_done(0, 0, 0);
            return Ok(Ok(Flow::Next));
        }
        if self.fmtonly && head == "SELECT" && find_top(tokens, 1, &["INTO"]).is_some() {
            self.statement_done(0, 0, 0);
            return Ok(Ok(Flow::Next));
        }
        if self.fmtonly && head == "SELECT" {
            self.ensure_names().await;
            if let Some(columns) = self.declared_columns(tokens) {
                tds::col_metadata(self.wire.reply(), &columns);
                self.statement_done(if self.nocount { 0 } else { tds::DONE_COUNT }, 0xc1, 0);
                return Ok(Ok(Flow::Next));
            }
        }
        // Logins, users, roles and permissions, as the engine's role
        // statements (`accounts`).
        let account = match head.as_str() {
            "CREATE" | "ALTER" | "DROP" | "GRANT" | "REVOKE" | "DENY" => super::accounts::translate(tokens),
            _ => None,
        };
        // Noted first: the connection may be cut off with the table made.
        let noted = match (&made_temp, &self.bridge) {
            (Some(table), Some(b)) => self.made.will_make(b, table),
            _ => false,
        };
        let r: Result<Flow, TsqlError> = match head.as_str() {
            _ if account.is_some() => match account.expect("checked just above") {
                Ok(statements) => {
                    let mut out = Ok(Flow::Next);
                    for sql in statements {
                        if let Err(e) = self.silent(&sql).await {
                            out = Err(error_from_engine(&e));
                            break;
                        }
                    }
                    self.statement_done(0, 0, 0);
                    out
                }
                Err(e) => Err(e),
            },
            "INSERT" if next == "BULK" => self.insert_bulk(tokens),
            "DECLARE" => self.declare(tokens, params).await,
            "DROP" if matches!(next.as_str(), "PROC" | "PROCEDURE") => {
                self.drop_procedure(tokens).await
            }
            "OPEN" | "CLOSE" | "FETCH" | "DEALLOCATE" => {
                self.cursor_statement(&head, tokens, params).await
            }
            _ if (head == "MERGE" || behind == Some("MERGE")) && self.rowcount_limit.is_some() => {
                Err(TsqlError::unsupported("MERGE under SET ROWCOUNT"))
            }
            _ if behind == Some("MERGE") || (head == "MERGE" && !super::merge::is_insert_only(tokens)) => {
                self.merge(tokens, params).await
            }
            "SET" if matches!(tokens.get(1).map(|t| &t.tok), Some(Tok::UserVar(_))) => {
                let Some(Tok::UserVar(name)) = tokens.get(1).map(|t| &t.tok) else {
                    unreachable!()
                };
                let name = name.clone();
                let op = tokens.get(2).map(|t| t.tok.clone());
                match op {
                    Some(Tok::Op(o)) if o == "=" => match self.evaluate(&tokens[3..], params).await
                    {
                        Ok(v) => self.assign(&name, v).map(|_| Flow::Next),
                        Err(e) => Err(e),
                    },
                    Some(Tok::Op(o)) if o.len() == 2 && o.ends_with('=') => {
                        // SET @x += 1
                        let mut expr =
                            vec![Token::new(Tok::UserVar(name.clone())), Token::op(&o[..1])];
                        expr.push(Token::op("("));
                        expr.extend(tokens[3..].iter().cloned());
                        expr.push(Token::op(")"));
                        match self.evaluate(&expr, params).await {
                            Ok(v) => self.assign(&name, v).map(|_| Flow::Next),
                            Err(e) => Err(e),
                        }
                    }
                    _ => Err(TsqlError::syntax("SET @variable needs '='")),
                }
                .map(|f| {
                    self.statement_done(0, 0, 0);
                    f
                })
            }
            "SET" => self.set_option(tokens, params).await.map(|f| {
                self.statement_done(0, 0, 0);
                f
            }),
            "PRINT" => match self.evaluate(&tokens[1..], params).await {
                Ok(v) => {
                    let msg = v.text().unwrap_or_default();
                    self.info_token(0, &msg);
                    Ok(Flow::Next)
                }
                Err(e) => Err(e),
            },
            "RAISERROR" => self.raiserror(tokens, params).await,
            "THROW" => {
                if tokens.len() == 1 {
                    Err(self.last_error.clone().unwrap_or_else(|| TsqlError::new(10704, "To rethrow an error, a THROW statement must be used inside a CATCH block.")))
                } else {
                    let args = split_commas(&tokens[1..]);
                    let number = render_value(&args[0])
                        .and_then(|v| v.parse().ok())
                        .unwrap_or(50000);
                    let message = match args.get(1) {
                        Some(a) => self
                            .evaluate(a, params)
                            .await
                            .map(|v| v.text().unwrap_or_default()),
                        None => Ok(String::new()),
                    };
                    match message {
                        Ok(m) => Err(TsqlError {
                            number,
                            class: 16,
                            state: 1,
                            message: m,
                            line: 0,
                        }),
                        Err(e) => Err(e),
                    }
                }
            }
            "RETURN" if tokens.len() > 1 => match self.evaluate(&tokens[1..], params).await {
                Ok(v) => {
                    let n = v
                        .text()
                        .and_then(|t| t.trim().parse::<f64>().ok())
                        .unwrap_or(0.0);
                    self.return_value = Some(n as i32);
                    Ok(Flow::Return)
                }
                Err(e) => Err(e),
            },
            "RETURN" => Ok(Flow::Return),
            "BREAK" => Ok(Flow::Break),
            "CONTINUE" => Ok(Flow::Continue),
            "USE" => {
                let db = tokens
                    .get(1)
                    .and_then(|t| t.ident())
                    .unwrap_or("")
                    .to_string();
                self.use_database(&db).await
            }
            "BEGIN" if matches!(next.as_str(), "TRAN" | "TRANSACTION" | "DISTRIBUTED") => {
                let r = self.begin(None).await;
                self.statement_done(0, 0, 0);
                r.map(|_| Flow::Next)
            }
            "COMMIT" => {
                let r = self.commit().await;
                self.statement_done(0, 0, 0);
                r.map(|_| Flow::Next)
            }
            "ROLLBACK" => {
                let mut name = None;
                let mut k = 1;
                if matches!(next.as_str(), "TRAN" | "TRANSACTION" | "WORK") {
                    k = 2;
                }
                if let Some(t) = tokens.get(k) {
                    name = t.ident().map(str::to_string);
                }
                let r = self.rollback(name.as_deref()).await;
                self.statement_done(0, 0, 0);
                r.map(|_| Flow::Next)
            }
            "SAVE" => {
                let name = tokens
                    .get(2)
                    .and_then(|t| t.ident())
                    .unwrap_or("")
                    .to_lowercase();
                if self.trancount == 0 {
                    Err(TsqlError::new(
                        628,
                        "Cannot issue SAVE TRANSACTION when there is no active transaction.",
                    ))
                } else {
                    let r = self
                        .silent(&format!("SAVEPOINT {}", ident_sql(&name)))
                        .await
                        .map_err(|e| self.engine_error(&e));
                    if r.is_ok() {
                        self.savepoints.push(name);
                    }
                    self.statement_done(0, 0, 0);
                    r.map(|_| Flow::Next)
                }
            }
            "EXEC" | "EXECUTE" => self.exec_statement(tokens, params).await,
            "WAITFOR" => Box::pin(self.wait_for(&next, tokens, params)).await,
            "GRANT" | "DENY" | "REVOKE" | "DBCC" | "BACKUP" | "RESTORE" | "GOTO" => {
                Err(TsqlError::unsupported(&head))
            }
            "KILL" => self.kill(tokens),
            "ALTER" if next == "DATABASE" => {
                // SET SINGLE_USER, RECOVERY, COLLATE …: storage and access
                // settings the engine does not have.
                self.statement_done(0, 0, 0);
                Ok(Flow::Next)
            }
            "CHECKPOINT" => {
                self.statement_done(0, 0, 0);
                Ok(Flow::Next)
            }
            "SELECT"
                if (matches!(tokens.get(1).map(|t| &t.tok), Some(Tok::UserVar(_)))
                    && tokens.get(2).is_some_and(|t| t.is_op("=")))
                    || (next == "DISTINCT"
                        && matches!(tokens.get(2).map(|t| &t.tok), Some(Tok::UserVar(_)))
                        && tokens.get(3).is_some_and(|t| t.is_op("="))) =>
            {
                self.assignment_select(text, tokens, params).await
            }
            _ => {
                // A DDL earlier in this batch recorded names (a CREATE
                // TABLE's declared spellings, its defaults' names): read
                // again, or the batch's next statement saw them missing.
                if self.names.dirty {
                    self.ensure_names().await;
                }
                self.fresh_extras().await;
                if let Some(p) = params {
                    p.used.lock().clear();
                }
                // The statement itself, for the error log: the batch's text
                // named another statement of it (ed: a failure logged against
                // the next one).
                self.current_text.clear();
                self.current_text.push_str(text);
                let translated =
                    self.translated(tokens.to_vec(), params, |t, env| translate::translate(text, t, env));
                match &translated {
                    Ok(f) => log::debug!(
                        "T-SQL {:?} -> {:?}",
                        crate::sqlcompat::render_text(tokens),
                        f.statements
                    ),
                    Err(e) => log::debug!(
                        "T-SQL {:?} refused: {}",
                        crate::sqlcompat::render_text(tokens),
                        e.message
                    ),
                }
                let translated = match translated {
                    Ok(mut f) if self.fmtonly && f.kind == Kind::Query => {
                        *self.recursion_levels.get_mut() = u32::MAX;
                        if let Some(last) = f.statements.last_mut() {
                            // LIMIT 0 on the query itself keeps its columns'
                            // declared types (a derived table loses their
                            // precision and length).
                            *last = no_rows(last);
                        }
                        Ok(f)
                    }
                    Ok(mut f) if self.rowcount_limit.is_some() && f.kind == Kind::Query => {
                        // The engine stops at the limit when the query has
                        // none of its own; `exchange` counts in any case.
                        if let (Some(limit), Some(last)) = (self.rowcount_limit, f.statements.last_mut()) {
                            let lower = last.to_ascii_lowercase();
                            if lower.starts_with("select ")
                                && ![" limit ", " offset ", " union ", " except ", " intersect ", " for ", " fetch "]
                                    .iter()
                                    .any(|w| lower.contains(w))
                            {
                                last.push_str(&format!(" LIMIT {limit}"));
                            }
                        }
                        Ok(f)
                    }
                    other => other,
                };
                match translated {
                    Ok(forward) => {
                        self.beside_wider = params.is_some_and(|p| self.reads_wider(tokens, p));
                        match self.forward(forward, params).await? {
                            Ok(()) => Ok(Flow::Next),
                            Err(e) => Err(e),
                        }
                    }
                    Err(e) => Err(e),
                }
            }
        };
        if let Some(name) = made_temp {
            if r.is_ok() {
                self.note_temp(name);
            } else if noted && let Some(b) = &self.bridge {
                self.made.forget(b, &name);
            }
        } else if r.is_ok() && head == "DROP" && next == "TABLE" && !self.made.is_empty() {
            for t in tokens {
                if let (Tok::Quoted(q), Some(b)) = (&t.tok, &self.bridge)
                    && q.starts_with(crate::sqlcompat::TEMP_PREFIX)
                {
                    self.made.forget(b, q);
                }
            }
        }
        // What an EXEC ran asked for its own.
        if self.extras_wants != wants {
            self.extras_wants = wants;
            self.extras_stale = true;
        }
        Ok(r)
    }

    async fn declare(
        &mut self,
        tokens: &[Token],
        params: Option<&ParamCtx>,
    ) -> Result<Flow, TsqlError> {
        if let Some(cursor) = routines::parse_cursor(tokens) {
            return self.declare_cursor(cursor?);
        }
        if matches!(tokens.get(1).map(|t| &t.tok), Some(Tok::UserVar(_)))
            && (crate::sqlcompat::kw(tokens, 2, "TABLE")
                || (crate::sqlcompat::kw(tokens, 2, "AS")
                    && crate::sqlcompat::kw(tokens, 3, "TABLE")))
        {
            return self.declare_table_var(tokens).await;
        }
        for part in split_commas(&tokens[1..]) {
            let Some(Tok::UserVar(name)) = part.first().map(|t| &t.tok) else {
                return Err(TsqlError::unsupported("DECLARE of a cursor"));
            };
            let name = name.clone();
            let mut k = 1;
            if part.get(k).is_some_and(|t| t.is_word("AS")) {
                k += 1;
            }
            let ty = part.get(k).and_then(|t| t.upper()).unwrap_or_default();
            if ty == "TABLE" {
                return Err(TsqlError::syntax("a table variable is declared on its own"));
            }
            if ty == "CURSOR" {
                return Err(TsqlError::unsupported("cursor variables"));
            }
            let string = matches!(
                ty.as_str(),
                "CHAR"
                    | "NCHAR"
                    | "VARCHAR"
                    | "NVARCHAR"
                    | "TEXT"
                    | "NTEXT"
                    | "SYSNAME"
                    | "XML"
                    | "UNIQUEIDENTIFIER"
            );
            let numeric = matches!(
                ty.as_str(),
                "INT"
                    | "BIGINT"
                    | "SMALLINT"
                    | "TINYINT"
                    | "BIT"
                    | "DECIMAL"
                    | "NUMERIC"
                    | "MONEY"
                    | "FLOAT"
                    | "REAL"
            );
            self.vars.insert(
                name.clone(),
                Var {
                    value: Value::Null,
                    string,
                    numeric,
                    ansi: matches!(ty.as_str(), "CHAR" | "VARCHAR" | "TEXT"),
                    declared: translate::type_tokens(part.get(k..).unwrap_or_default()),
                },
            );
            if let Some(eq) = part.iter().position(|t| t.is_op("=")) {
                let v = self.evaluate(&part[eq + 1..], params).await?;
                self.assign(&name, v)?;
            }
        }
        Ok(Flow::Next)
    }

    async fn assignment_select(
        &mut self,
        text: &str,
        tokens: &[Token],
        params: Option<&ParamCtx>,
    ) -> Result<Flow, TsqlError> {
        if let Some(p) = params {
            p.used.lock().clear();
        }
        let Some((sql, names, accumulates)) =
            self.translated(tokens.to_vec(), params, |t, env| translate::assignment_select(text, &t, env))?
        else {
            return Err(TsqlError::syntax("an assignment SELECT was expected"));
        };
        let bound = bound_values(params);
        let (oids, mut rows) = self
            .fetch(&sql, &bound)
            .await
            .map_err(|e| self.engine_error(&e))?;
        if let Some(limit) = self.rowcount_limit {
            rows.truncate(limit.min(usize::MAX as u64) as usize);
        }
        if accumulates && rows.len() > 1 {
            return Err(TsqlError::unsupported(
                "SELECT @v = … @v … over more than one row (it folds row by row; use STRING_AGG or SUM)",
            ));
        }
        // The last row's values, as SQL Server leaves them.
        if let Some(row) = rows.last() {
            for (k, name) in names.iter().enumerate() {
                let v = value_of(
                    oids.get(k).copied().unwrap_or(25),
                    row.get(k).cloned().flatten(),
                );
                self.assign(name, v)?;
            }
        }
        self.rowcount = rows.len() as i64;
        self.statement_done(
            if self.nocount { 0 } else { tds::DONE_COUNT },
            0xc1,
            rows.len() as u64,
        );
        Ok(Flow::Next)
    }

    async fn raiserror(
        &mut self,
        tokens: &[Token],
        params: Option<&ParamCtx>,
    ) -> Result<Flow, TsqlError> {
        let mut inner = &tokens[1..];
        if inner.first().is_some_and(|t| t.is_op("(")) {
            let close = crate::sqlcompat::matching_paren(inner, 0).unwrap_or(inner.len() - 1);
            inner = &inner[1..close];
        }
        let args = split_commas(inner);
        if args.len() < 3 {
            return Err(TsqlError::syntax(
                "RAISERROR needs a message, a severity and a state",
            ));
        }
        let msg = self
            .evaluate(&args[0], params)
            .await?
            .text()
            .unwrap_or_default();
        let severity = render_value(&args[1])
            .and_then(|v| v.parse::<u8>().ok())
            .unwrap_or(16);
        let state = render_value(&args[2])
            .and_then(|v| v.parse::<u8>().ok())
            .unwrap_or(1);
        let mut values = Vec::new();
        for a in args.iter().skip(3) {
            values.push(
                self.evaluate(a, params)
                    .await?
                    .text()
                    .unwrap_or_else(|| "(null)".into()),
            );
        }
        // %s, %d, %i substituted in order.
        let mut text = String::new();
        let mut it = values.into_iter();
        let mut chars = msg.chars().peekable();
        while let Some(c) = chars.next() {
            if c == '%' {
                let mut spec = String::new();
                while let Some(&n) = chars.peek() {
                    chars.next();
                    if n.is_ascii_alphabetic() {
                        spec.push(n);
                        break;
                    }
                }
                if spec.is_empty() {
                    text.push('%');
                } else {
                    text.push_str(&it.next().unwrap_or_default());
                }
            } else {
                text.push(c);
            }
        }
        if severity <= 10 {
            self.info_token(50000, &text);
            Ok(Flow::Next)
        } else {
            Err(TsqlError {
                number: 50000,
                class: severity.min(18),
                state,
                message: text,
                line: 0,
            })
        }
    }

    async fn use_database(&mut self, shown: &str) -> Result<Flow, TsqlError> {
        let db = resolve_database(&self.shared, shown).to_string();
        let db = db.as_str();
        if self.bridge().in_block() {
            return Err(TsqlError::new(
                574,
                "USE inside a transaction is not supported: COMMIT or ROLLBACK first.",
            ));
        }
        // One the policy hides is answered as one that is not there, under the
        // name the client gave: `master` is the operator's database, and
        // another spelling of a customer's name would come back as it is.
        let visible = {
            let ctx = crate::core::policy_hooks::SessionContext {
                role: &self.login.user,
                database: &self.login.database,
                protocol: "tds",
                superuser: self.login.superuser,
            };
            crate::core::policy_hooks::tenancy().may_see_database(&ctx, db)
        };
        if !visible || self.shared.catalog.get(db).is_none() {
            return Err(TsqlError::new(
                911,
                format!(
                    "Database '{shown}' does not exist. Make sure that the name is entered correctly."
                ),
            ));
        }
        let old = self.bridge().database_name.clone();
        if old != db {
            self.prepared.clear();
            self.open(db).await?;
            self.database_shown = self.database_names().await.get(db).cloned().unwrap_or_default();
        }
        tds::env_change_text(self.wire.reply(), 1, shown, &old);
        self.info_token(5701, &format!("Changed database context to '{shown}'."));
        self.statement_done(0, 0, 0);
        Ok(Flow::Next)
    }

    async fn set_option(&mut self, tokens: &[Token], params: Option<&ParamCtx>) -> Result<Flow, TsqlError> {
        // `SET ANSI_NULLS, QUOTED_IDENTIFIER ON`: each takes the value.
        let mut options = vec![tokens.get(1).and_then(|t| t.upper()).unwrap_or_default()];
        while tokens.get(options.len() * 2).is_some_and(|t| t.is_op(",")) {
            options.push(tokens.get(options.len() * 2 + 1).and_then(|t| t.upper()).unwrap_or_default());
        }
        for option in &options {
            self.set_one_option(option, options.len() > 1, tokens, params).await?;
        }
        Ok(Flow::Next)
    }

    /// `option` (upper case) of the SET statement `tokens`; `listed` when it
    /// names several.
    async fn set_one_option(
        &mut self,
        option: &str,
        listed: bool,
        tokens: &[Token],
        params: Option<&ParamCtx>,
    ) -> Result<(), TsqlError> {
        let words: Vec<String> = tokens.iter().skip(1).filter_map(|t| t.upper()).collect();
        let on = || words.last().map(|w| w == "ON").unwrap_or(false);
        match option {
            "NOCOUNT" => self.nocount = on(),
            "XACT_ABORT" => self.xact_abort = on(),
            "IMPLICIT_TRANSACTIONS" => self.implicit_transactions = on(),
            "TRANSACTION" | "TRAN" => {
                let at = words.iter().position(|w| w == "LEVEL").ok_or_else(|| {
                    TsqlError::syntax("SET TRANSACTION ISOLATION LEVEL was expected")
                })?;
                let level = match (
                    words.get(at + 1).map(String::as_str),
                    words.get(at + 2).map(String::as_str),
                ) {
                    (Some("READ"), Some("UNCOMMITTED")) => "READ UNCOMMITTED",
                    (Some("READ"), Some("COMMITTED")) => "READ COMMITTED",
                    (Some("REPEATABLE"), _) => "REPEATABLE READ",
                    (Some("SERIALIZABLE"), _) | (Some("SNAPSHOT"), _) => "SERIALIZABLE",
                    _ => return Err(TsqlError::syntax("an isolation level was expected")),
                };
                self.silent(&format!(
                    "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL {level}"
                ))
                .await
                .map_err(|e| self.engine_error(&e))?;
            }
            "LOCK_TIMEOUT" => {
                let ms: i64 = tokens
                    .get(2)
                    .and_then(|t| match &t.tok {
                        Tok::Num(n) => n.parse().ok(),
                        _ => None,
                    })
                    .or_else(|| {
                        if tokens.get(2).is_some_and(|t| t.is_op("-")) {
                            Some(-1)
                        } else {
                            None
                        }
                    })
                    .unwrap_or(-1);
                let value = if ms < 0 { 0 } else { ms.max(1) };
                self.silent(&format!("SET lock_timeout = {value}"))
                    .await
                    .map_err(|e| self.engine_error(&e))?;
            }
            "ROWCOUNT" => {
                let n = self
                    .evaluate(&tokens[2..], params)
                    .await?
                    .text()
                    .and_then(|t| t.trim().parse::<u64>().ok())
                    .ok_or_else(|| TsqlError::syntax("SET ROWCOUNT takes a number of rows"))?;
                self.rowcount_limit = (n > 0).then_some(n);
            }
            "CONTEXT_INFO" => {
                let mut bytes = match self.evaluate_hex(&tokens[2..], params).await? {
                    Some(b) if b.len() <= 128 => b,
                    _ => return Err(TsqlError::syntax("SET CONTEXT_INFO takes a varbinary(128)")),
                };
                bytes.resize(128, 0);
                self.context_info = Some(bytes);
            }
            "FMTONLY" => self.fmtonly = on(),
            "NOEXEC" => self.noexec = on(),
            // Settled before the batch ran (`held_back`), which reads it alone.
            "PARSEONLY" if listed && on() => return Err(TsqlError::unsupported("SET PARSEONLY ON in a list of options")),
            "PARSEONLY" => {}
            "SHOWPLAN_ALL" | "SHOWPLAN_TEXT" | "SHOWPLAN_XML" if on() => return Err(plan::not_alone()),
            // These would change answers the engine gives one way: taken at
            // the value it works by, which drivers send, and refused at any
            // other.
            "CONCAT_NULL_YIELDS_NULL" if !on() => {
                return Err(TsqlError::unsupported("SET CONCAT_NULL_YIELDS_NULL OFF"));
            }
            "NUMERIC_ROUNDABORT" if on() => return Err(TsqlError::unsupported("SET NUMERIC_ROUNDABORT ON")),
            "DATEFIRST" => {
                let day = self.evaluate(&tokens[2..], params).await?.text().unwrap_or_default();
                if day.trim() != "7" {
                    return Err(TsqlError::unsupported(format!("SET DATEFIRST {} (the week starts on day 7, Sunday)", day.trim())));
                }
            }
            "LANGUAGE" => {
                let name = match tokens.get(2).and_then(|t| t.ident()) {
                    Some(n) => n.to_string(),
                    None => self.evaluate(&tokens[2..], params).await?.text().unwrap_or_default(),
                };
                if !["us_english", "English"].iter().any(|n| n.eq_ignore_ascii_case(name.trim())) {
                    return Err(TsqlError::unsupported(format!("SET LANGUAGE {} (us_english is)", name.trim())));
                }
            }
            // `SET (…)` is the tail of an ALTER refused before it.
            "" if tokens.get(1).is_some_and(|t| t.is_op("(")) => {}
            "" => return Err(TsqlError::syntax("Incorrect syntax near the keyword 'SET'.")),
            o if WITHOUT_EFFECT.contains(&o) => {}
            // `SET CONSTRAINTS ALL DEFERRED`, `SET ROLE r`: no T-SQL option.
            // Passed over, it told a client that asked for something else
            // that it was done.
            _ => {
                let written = tokens.iter().skip(1).filter_map(|t| t.ident()).find(|w| w.eq_ignore_ascii_case(option));
                let mut e = TsqlError::new(195, format!("'{}' is not a recognized SET option.", written.unwrap_or(option)));
                e.class = 15;
                return Err(e);
            }
        }
        Ok(())
    }

    /// `0x…` or a binary variable's bytes; `None` for anything else.
    async fn evaluate_hex(&mut self, tokens: &[Token], params: Option<&ParamCtx>) -> Result<Option<Vec<u8>>, TsqlError> {
        if let [t] = tokens
            && let Tok::Hex(b) = &t.tok
        {
            return Ok(Some(b.clone()));
        }
        Ok(match self.evaluate(tokens, params).await? {
            Value::Bytes(b) => Some(b),
            // A binary the engine answered, as its text.
            Value::Str(s) => s.strip_prefix("\\x").and_then(|h| {
                (0..h.len()).step_by(2).map(|k| h.get(k..k + 2).and_then(|b| u8::from_str_radix(b, 16).ok())).collect()
            }),
            _ => None,
        })
    }

    /// Whether the login sees an object of this (engine) name.
    fn object_seen(&self, name: &str) -> bool {
        let database = &self.bridge.as_ref().expect("an open session has a bridge").database;
        database.has_table(name)
            || self.extras.views.iter().any(|v| v.name == name)
            || self.routine_cache.iter().flatten().any(|(n, _)| n == name)
    }

    /// `WAITFOR DELAY 'hh:mm[:ss[.mmm]]'` and `WAITFOR TIME 'hh:mm[:ss]'`, a
    /// string or a variable. The wait is a statement of the session: its
    /// `statement_timeout`, a tenant's limit, a cancel and the end of the
    /// session stop it.
    async fn wait_for(&mut self, kind: &str, tokens: &[Token], params: Option<&ParamCtx>) -> Result<Flow, TsqlError> {
        if !matches!(kind, "DELAY" | "TIME") {
            return Err(TsqlError::unsupported("WAITFOR other than DELAY and TIME"));
        }
        let mut time = tokens.get(2..).unwrap_or_default();
        while let Some((last, before)) = time.split_last()
            && last.is_op(";")
        {
            time = before;
        }
        let (text, dated) = match time {
            [t] => match &t.tok {
                Tok::Str(s) => (String::from_utf8_lossy(s).into_owned(), false),
                Tok::UserVar(_) => match self.evaluate(time, params).await? {
                    Value::Int(_) => {
                        return Err(TsqlError::new(9815, "Waitfor delay and waitfor time cannot be of type int."));
                    }
                    // A datetime variable holds a date too.
                    value => (value.text().unwrap_or_default(), true),
                },
                _ => return Err(TsqlError::syntax("Incorrect syntax near the keyword 'WAITFOR'.")),
            },
            _ => return Err(TsqlError::syntax("Incorrect syntax near the keyword 'WAITFOR'.")),
        };
        let Some(wanted) = time_of_day(&text, dated) else {
            let mut e =
                TsqlError::new(148, format!("Incorrect time syntax in time string '{text}' used with WAITFOR."));
            e.class = 15;
            return Err(e);
        };
        let seconds = if kind == "DELAY" {
            wanted
        } else {
            // The next time the server's clock shows it, which is the clock
            // GETDATE() reads; in a transaction that one stands still.
            let (_, rows) = self
                .read_guarded("SELECT clock_timestamp()::timestamp AS t", false)
                .await
                .map_err(|e| self.engine_error(&e))?;
            let now = rows
                .into_iter()
                .next()
                .and_then(|r| r.into_iter().next().flatten())
                .and_then(|t| time_of_day(&t, true))
                .ok_or_else(|| TsqlError::new(148, "The server's time could not be read."))?;
            (wanted - now).rem_euclid(86_400.0)
        };
        self.wait(std::time::Duration::from_secs_f64(seconds)).await.map(|_| Flow::Next)
    }

    /// `sp_helptext`: an object's definition, a row a line.
    async fn help_text(&mut self, object: &str) -> Result<Flow, TsqlError> {
        self.refresh_routines_for("sys.sql_modules").await;
        let query = format!("SELECT OBJECT_DEFINITION(OBJECT_ID(N'{}')) AS d", object.replace('\'', "''"));
        let tokens = self.tokens_of(&query)?;
        let forward = self.translated(tokens, None, |t, env| translate::translate(&query, t, env))?;
        let sql = forward.statements.last().cloned().unwrap_or_default();
        let (_, rows) = self.read_guarded(&sql, false).await.map_err(|e| self.engine_error(&e))?;
        let Some(text) = rows.into_iter().next().and_then(|r| r.into_iter().next().flatten()) else {
            let name = engine_key(&lex::last_name_part(object).to_lowercase()).into_owned();
            return Err(if self.object_seen(&name) {
                TsqlError::new(15197, format!("There is no text for object '{object}'."))
            } else {
                self.no_object(object)
            });
        };
        let rows = text.split_inclusive('\n').flat_map(text_rows).map(|l| vec![Some(l)]).collect();
        self.send_rows(&[cursors::field("Text", 1043, 255 + 4)], rows);
        Ok(Flow::Next)
    }

    fn no_object(&self, object: &str) -> TsqlError {
        let database = Scope { s: self, params: None }.database_name().to_string();
        TsqlError::new(15009, format!("The object '{object}' does not exist in database '{database}' or is invalid for this operation."))
    }

    /// `sp_addextendedproperty`, `sp_updateextendedproperty` and
    /// `sp_dropextendedproperty` of `MS_Description`: the comment on a
    /// table, a view or one of their columns, the one property kept.
    async fn extended_property(&mut self, procedure: &str, named: &[(Option<String>, Option<String>)]) -> Result<Flow, TsqlError> {
        let dropping = procedure == "sp_dropextendedproperty";
        // sp_dropextendedproperty takes no value.
        let at = |k: usize| if dropping && k > 0 { k - 1 } else { k };
        let arg = |name: &str, k: usize| catalog::argument(named, name, at(k)).map(str::to_string);
        let property = arg("name", 0).unwrap_or_default();
        if !property.eq_ignore_ascii_case("MS_Description") {
            return Err(TsqlError::unsupported(format!("the extended property '{property}' (only MS_Description, a comment, is kept)")));
        }
        let value = if dropping { None } else { arg("value", 1) };
        let level = |n: &str, k: usize| arg(n, k).map(|t| t.to_ascii_uppercase());
        let (kind, object) = match (level("level1type", 4).as_deref(), arg("level1name", 5)) {
            (Some("TABLE"), Some(o)) => ("TABLE", o),
            (Some("VIEW"), Some(o)) => ("VIEW", o),
            _ => return Err(TsqlError::unsupported("an extended property of anything but a table, a view or a column")),
        };
        let column = match (level("level2type", 6).as_deref(), arg("level2name", 7)) {
            (None, _) => None,
            (Some("COLUMN"), Some(c)) => Some(c),
            _ => return Err(TsqlError::unsupported("an extended property of a constraint, an index or a parameter")),
        };
        self.extras_wants = Wants { any: true, views: true, columns: false, comments: true, ..self.extras_wants };
        self.read_extras().await;
        let relation = engine_key(&lex::encode_dots(object.to_lowercase())).into_owned();
        let shown = match &column {
            None => format!("dbo.{object}"),
            Some(c) => format!("dbo.{object}.{c}"),
        };
        if !self.object_seen(&relation) {
            return Err(TsqlError::new(15135, format!("Object is invalid. Extended properties are not permitted on '{shown}', or the object does not exist.")));
        }
        let key = column.as_deref().map(|c| engine_key(&lex::encode_dots(c.to_lowercase())).into_owned());
        let there = self.extras.comments.iter().any(|(t, c, _)| {
            *t == relation && c.as_ref().map(|c| c.to_lowercase()) == key
        });
        if procedure == "sp_addextendedproperty" && there {
            return Err(TsqlError::new(15233, format!("Property cannot be added. Property '{property}' already exists for '{shown}'.")));
        }
        if procedure != "sp_addextendedproperty" && !there {
            return Err(TsqlError::new(15217, format!("Property cannot be updated or deleted. Property '{property}' does not exist for '{shown}'.")));
        }
        let body = value.as_deref().map_or_else(|| "NULL".to_string(), translate::sql_str);
        let table = ident_sql(&lex::encode_dots(object));
        let sql = match &column {
            None => format!("COMMENT ON {kind} {table} IS {body}"),
            Some(c) => format!("COMMENT ON COLUMN {table}.{} IS {body}", ident_sql(&lex::encode_dots(c.clone()))),
        };
        self.silent_guarded(&sql).await.map_err(|e| self.engine_error(&e))?;
        self.extras_stale = true;
        self.statement_done(0, 0, 0);
        Ok(Flow::Next)
    }

    /// The columns `sql` answers, none of it run; empty for one that answers
    /// none.
    async fn describe_sql(&mut self, sql: &str, declarations: &str) -> Result<Vec<PgField>, TsqlError> {
        let decls = parse_declarations(declarations)?;
        let values = vec![ParamValue::Null; decls.len()];
        let ctx = ParamCtx { decls, values, used: parking_lot::Mutex::new(Vec::new()) };
        let room = room_to_read(self.bridge.as_ref().map_or("", |b| b.database.name.as_str()), sql).await?;
        let tokens = self.tokens_of(sql)?;
        drop(room);
        self.refresh_routines_for(sql).await;
        let Some(tokens) = first_query(&self.statements_of(&tokens)?).map(<[Token]>::to_vec) else { return Ok(Vec::new()) };
        let forward = self.translated(tokens, Some(&ctx), |t, env| translate::translate(sql, t, env))?;
        if forward.kind != Kind::Query {
            return Err(TsqlError::unsupported("describing a statement that writes"));
        }
        *self.recursion_levels.get_mut() = u32::MAX;
        let query = no_rows(forward.statements.last().map(String::as_str).unwrap_or_default());
        let bound = bound_values(Some(&ctx));
        let (fields, _) = self.fetch_guarded(&query, &bound).await.map_err(|e| self.engine_error(&e))?;
        Ok(self.fields_shown(fields, &forward))
    }

    /// [`Self::fetch_fields`], savepoint-guarded in a transaction.
    async fn fetch_guarded(
        &mut self,
        sql: &str,
        params: &[(i16, Option<Vec<u8>>, u32)],
    ) -> Result<(Vec<PgField>, Vec<Vec<Option<String>>>), PgNotice> {
        let guard = self.bridge().in_block();
        if guard {
            self.silent(&format!("SAVEPOINT {ROUTINE_SAVEPOINT}")).await?;
        }
        let r = self.fetch_fields(sql, params).await;
        if guard {
            if r.is_err() {
                let _ = self.silent(&format!("ROLLBACK TO SAVEPOINT {ROUTINE_SAVEPOINT}")).await;
            }
            let _ = self.silent(&format!("RELEASE SAVEPOINT {ROUTINE_SAVEPOINT}")).await;
        }
        r
    }

    /// The engine's columns as `exchange` sends `forward`'s: their declared
    /// names, no name for an expression, a time read with its 100 ns digit as
    /// that time type.
    fn fields_shown(&self, fields: Vec<PgField>, forward: &Forward) -> Vec<PgField> {
        fields
            .into_iter()
            .map(|mut f| {
                let tick = forward.ticks.iter().find(|(n, t)| *n == f.name && tick_carrier(t) == f.type_oid).map(|(_, t)| *t);
                (f.type_oid, f.type_modifier) = match tick {
                    None => (f.type_oid, f.type_modifier),
                    Some("int") => (23, -1),
                    Some("tinyint") => (20, crate::core::db_type::U8_TYPMOD),
                    Some("smallint") => (21, -1),
                    Some("datetimeoffset") => (1184, -1),
                    Some("time") => (1083, -1),
                    Some(_) => (1114, -1),
                };
                if f.name.starts_with("?column?") {
                    f.name = String::new();
                } else if f.table_oid != 0 && !forward.aliases.iter().any(|a| *a == f.name) {
                    f.name = self.names.column_shown(&f.name, f.table_oid);
                }
                f
            })
            .collect()
    }

    /// The API cursor procedures (`sp_cursoropen`, …), by their arguments in
    /// order: ODBC, OLE DB and JDBC call them for a cursor of the server's.
    /// The rows are read when it opens (a static, read-only cursor, which the
    /// scroll and concurrency options answer). Returns the output
    /// arguments' values by place.
    async fn api_cursor(&mut self, name: &str, args: &[tds::Param]) -> Result<Vec<(usize, i64)>, TsqlError> {
        let text = |k: usize| match args.get(k).map(|p| &p.value) {
            Some(ParamValue::Text(t)) => t.clone(),
            Some(ParamValue::Bytes(b)) => String::from_utf8_lossy(b).into_owned(),
            _ => String::new(),
        };
        let int = |k: usize| match args.get(k).map(|p| &p.value) {
            Some(ParamValue::Text(t)) => t.trim().parse::<i64>().ok(),
            _ => None,
        };
        let rest = |k: usize| &args[k.min(args.len())..];
        match name {
            "sp_cursoropen" => {
                let decls = parse_declarations(&text(5))?;
                let values = bind_values(&decls, rest(6));
                let (cursor, rows) = self.open_api_cursor(&text(1), decls, values).await?;
                Ok(vec![(0, cursor), (2, cursors::scroll_answered(int(2))), (3, cursors::READ_ONLY), (4, rows)])
            }
            "sp_cursorprepare" => {
                let handle = self.prepare_text(text(2), &text(1))?;
                Ok(vec![(0, handle), (4, cursors::scroll_answered(int(4))), (5, cursors::READ_ONLY)])
            }
            "sp_cursorprepexec" => {
                let handle = self.prepare_text(text(3), &text(2))?;
                let decls = parse_declarations(&text(2))?;
                let values = bind_values(&decls, rest(7));
                let (cursor, rows) = self.open_api_cursor(&text(3), decls, values).await?;
                Ok(vec![(0, handle), (1, cursor), (4, cursors::scroll_answered(int(4))), (5, cursors::READ_ONLY), (6, rows)])
            }
            "sp_cursorexecute" => {
                let prepared = int(0)
                    .and_then(|h| i32::try_from(h).ok())
                    .and_then(|h| self.prepared.get(&h).cloned())
                    .ok_or_else(|| TsqlError::new(8179, "Could not find prepared statement with handle."))?;
                let values = bind_values(&prepared.decls, rest(5));
                let (cursor, rows) = self.open_api_cursor(&prepared.sql, prepared.decls, values).await?;
                Ok(vec![(1, cursor), (2, cursors::scroll_answered(int(2))), (3, cursors::READ_ONLY), (4, rows)])
            }
            "sp_cursorunprepare" => {
                if let Some(h) = int(0).and_then(|h| i32::try_from(h).ok()) {
                    self.prepared.remove(&h);
                }
                Ok(Vec::new())
            }
            "sp_cursorfetch" => {
                let cursor = self.api_cursor_of(int(0))?;
                let kind = int(1).unwrap_or(cursors::NEXT);
                if kind & cursors::INFO != 0 {
                    return Ok(vec![(2, cursor.position()), (3, cursor.rows.len() as i64)]);
                }
                let window = cursor
                    .fetch(kind, int(2).unwrap_or(0), int(3).unwrap_or(1))
                    .ok_or_else(|| TsqlError::new(16911, format!("The fetch type {kind} is not one sp_cursorfetch takes.")))?;
                let (fields, rows) = (cursor.fields.clone(), cursor.rows[window].to_vec());
                self.send_rows(&fields, rows);
                Ok(Vec::new())
            }
            "sp_cursorclose" => {
                if int(0) == Some(-1) {
                    self.server_cursors.clear();
                    return Ok(Vec::new());
                }
                self.api_cursor_of(int(0))?;
                if let Some(h) = int(0).and_then(|h| i32::try_from(h).ok()) {
                    self.server_cursors.remove(&h);
                }
                Ok(Vec::new())
            }
            // A cursor's name, for a positioned update, which is refused.
            "sp_cursoroption" => Ok(Vec::new()),
            _ => Err(TsqlError::unsupported("an update through an API cursor (its cursors are read-only)")),
        }
    }

    fn api_cursor_of(&mut self, handle: Option<i64>) -> Result<&mut cursors::ServerCursor, TsqlError> {
        // 0 is no cursor's handle.
        let handle = handle.and_then(|h| i32::try_from(h).ok()).unwrap_or(0);
        match self.server_cursors.get_mut(&handle) {
            Some(open) => Ok(&mut open.cursor),
            None => Err(TsqlError::new(16909, "The cursor identifier value provided is not valid.")),
        }
    }

    fn prepare_text(&mut self, sql: String, declarations: &str) -> Result<i64, TsqlError> {
        let decls = parse_declarations(declarations)?;
        let (sql, kept) = self.kept_statement(&sql, declarations.len(), decls.len())?;
        let handle = self.next_handle;
        self.next_handle += 1;
        self.prepared.insert(handle, Prepared { sql, decls, _kept: kept });
        Ok(i64::from(handle))
    }

    /// A statement to prepare, as the sessions that prepared the same share
    /// it, and its place among what the session keeps, where that is counted.
    fn kept_statement(
        &mut self,
        sql: &str,
        declarations: usize,
        params: usize,
    ) -> Result<(StdArc<str>, Option<StdArc<crate::core::kept::Kept>>), TsqlError> {
        let database = self.bridge().database_name.clone();
        let bytes = crate::core::kept::statement_bytes(sql.len() + declarations, params);
        let sql = self.kept.text(&database, sql);
        match self.kept.keep_statement(&database, bytes, true, Some(&sql)) {
            Ok(kept) => Ok((sql, kept.map(StdArc::new))),
            Err(full) => Err(TsqlError::new(701, full.message())),
        }
    }

    /// Runs `sql` into a cursor and answers its columns; its handle and row
    /// count. A statement that is no single SELECT runs as it is, with no
    /// cursor (handle 0), as SQL Server does.
    async fn open_api_cursor(&mut self, sql: &str, decls: Vec<Decl>, values: Vec<ParamValue>) -> Result<(i64, i64), TsqlError> {
        let ctx = ParamCtx { decls, values, used: parking_lot::Mutex::new(Vec::new()) };
        let room = room_to_read(self.bridge.as_ref().map_or("", |b| b.database.name.as_str()), sql).await?;
        let tokens = self.tokens_of(sql)?;
        drop(room);
        let stmts = self.statements_of(&tokens)?;
        let query = match &stmts[..] {
            [Stmt::Simple(t)] if (kw(t, 0, "SELECT") || kw(t, 0, "WITH"))
                && find_top(t, 0, &["INTO"]).is_none()
                && translate::with_write::verb(t).is_none() =>
            {
                Some(t.clone())
            }
            _ => None,
        };
        let Some(query) = query else {
            Box::pin(self.nested_batch(sql, Some(&ctx))).await?;
            return Ok((0, -1));
        };
        self.refresh_routines_for(sql).await;
        let query = self.bind_names(&query).unwrap_or(query);
        let forward = self.translated(query, Some(&ctx), |t, env| translate::translate(sql, t, env))?;
        if forward.kind != Kind::Query || forward.statements.len() != 1 {
            return Err(TsqlError::unsupported("an API cursor over a statement that writes"));
        }
        let bound = bound_values(Some(&ctx));
        let (fields, mut rows) = self.fetch_guarded(&forward.statements[0], &bound).await.map_err(|e| self.engine_error(&e))?;
        let mut fields = self.fields_shown(fields, &forward);
        // A numeric of no declared scale: the most any row needs, the same
        // in every fetch.
        for (k, f) in fields.iter_mut().enumerate().filter(|(_, f)| f.type_oid == 1700 && f.type_modifier < 4) {
            let (mut int, mut frac) = (1usize, 0usize);
            for v in rows.iter().filter_map(|r| r.get(k)?.as_deref()) {
                let (i, d) = tds::decimal_shape(v);
                (int, frac) = (int.max(i), frac.max(d));
            }
            let frac = frac.min(38 - int.min(38));
            f.type_modifier = ((((int + frac).clamp(1, 38) as i32) << 16) | frac as i32) + 4;
        }
        // Each row's state, the last column of every fetch: 1, fetched.
        fields.push(cursors::field("ROWSTAT", 23, -1));
        for row in &mut rows {
            row.push(Some("1".to_string()));
        }
        let bytes: usize = rows
            .iter()
            .map(|r| (r.len() + 1) * std::mem::size_of::<Option<String>>() + r.iter().flatten().map(String::len).sum::<usize>())
            .sum();
        let database = self.bridge().database_name.clone();
        let kept = self
            .kept
            .keep(&database, bytes as u64, false)
            .map_err(|_| TsqlError::new(701, "the cursors and prepared statements of this database's sessions take all the memory they may"))?;
        let count = rows.len() as i64;
        self.send_rows(&fields, Vec::new());
        let handle = self.next_handle;
        self.next_handle += 1;
        let cursor = i64::from(handle);
        self.server_cursors.insert(handle, ApiCursor { cursor: cursors::ServerCursor::new(fields, rows), _kept: kept });
        Ok((cursor, count))
    }

    /// EXEC: a string as a batch, or one of the system procedures.
    async fn exec_statement(
        &mut self,
        tokens: &[Token],
        params: Option<&ParamCtx>,
    ) -> Result<Flow, TsqlError> {
        let rest = &tokens[1..];
        if rest.first().is_some_and(|t| t.is_op("(")) {
            // EXEC('…') / EXEC(@sql)
            let close = crate::sqlcompat::matching_paren(rest, 0)
                .ok_or_else(|| TsqlError::syntax("unbalanced EXEC"))?;
            let sql = self
                .evaluate(&rest[1..close], params)
                .await?
                .text()
                .unwrap_or_default();
            return self.nested_batch(&sql, None).await;
        }
        // EXEC @rc = proc …
        let mut rest = rest;
        let mut status_var = None;
        if let (Some(Tok::UserVar(v)), Some(eq)) = (rest.first().map(|t| &t.tok), rest.get(1)) {
            if eq.is_op("=") {
                status_var = Some(v.clone());
                rest = &rest[2..];
            }
        }
        let mut k = 0;
        let mut name = String::new();
        while rest.get(k).is_some_and(|t| t.is_op(".")) {
            k += 1;
        }
        while let Some(t) = rest.get(k) {
            if let Some(i) = t.ident() {
                name = i.to_lowercase();
                k += 1;
                if rest.get(k).is_some_and(|d| d.is_op(".")) {
                    k += 1;
                    continue;
                }
            }
            break;
        }
        let args = split_commas(&rest[k..]);
        let mut values = Vec::new();
        let mut named: Vec<(Option<String>, Value)> = Vec::new();
        let mut proc_args = Vec::new();
        let mut out_vars: Vec<Option<String>> = Vec::new();
        for a in &args {
            if a.is_empty() {
                continue;
            }
            let mut a = &a[..];
            let mut output = false;
            if a.last()
                .is_some_and(|t| t.is_word("OUTPUT") || t.is_word("OUT"))
            {
                output = true;
                a = &a[..a.len() - 1];
            }
            let mut arg_name = None;
            if let (Some(Tok::UserVar(n)), Some(eq)) = (a.first().map(|t| &t.tok), a.get(1)) {
                if eq.is_op("=") {
                    arg_name = Some(n.clone());
                    a = &a[2..];
                }
            }
            let out_var = match (output, a) {
                (false, _) => None,
                (true, [t]) => match &t.tok {
                    Tok::UserVar(v) => Some(v.clone()),
                    _ => {
                        return Err(TsqlError::new(
                            179,
                            "Cannot use the OUTPUT option when passing a constant to a stored procedure.",
                        ));
                    }
                },
                (true, _) => {
                    return Err(TsqlError::new(
                        179,
                        "Cannot use the OUTPUT option when passing a constant to a stored procedure.",
                    ));
                }
            };
            let v = if matches!(a, [t] if t.is_word("DEFAULT")) {
                None
            } else {
                Some(self.evaluate(a, params).await?)
            };
            let plain = v.clone().unwrap_or(Value::Null);
            if arg_name.is_none() {
                values.push(plain.clone());
            }
            named.push((arg_name.clone(), plain));
            proc_args.push(ProcArg {
                name: arg_name,
                value: v,
                output,
            });
            out_vars.push(out_var);
        }
        // The arguments as text, for the help procedures.
        let named_texts: Vec<(Option<String>, Option<String>)> = named.iter().map(|(n, v)| (n.clone(), v.text())).collect();
        match name.as_str() {
            "sp_helptext" => {
                let object = catalog::argument(&named_texts, "objname", 0).unwrap_or_default().to_string();
                self.help_text(&object).await
            }
            "sp_addextendedproperty" | "sp_updateextendedproperty" | "sp_dropextendedproperty" => {
                self.extended_property(&name, &named_texts).await
            }
            "sp_describe_first_result_set" => {
                let sql = catalog::argument(&named_texts, "tsql", 0).unwrap_or_default().to_string();
                let declarations = catalog::argument(&named_texts, "params", 1).unwrap_or_default().to_string();
                let fields = self.describe_sql(&sql, &declarations).await?;
                let (columns, rows) = cursors::described(&fields);
                self.send_rows(&columns, rows);
                Ok(Flow::Next)
            }
            // The registry of a Windows server: nothing is found in it, and
            // an output keeps what it had.
            "xp_regread" | "xp_instance_regread" => {
                self.statement_done(0, 0, 0);
                Ok(Flow::Next)
            }
            cursor if cursor.starts_with("sp_cursor") => {
                let args: Vec<tds::Param> = named
                    .iter()
                    .map(|(_, v)| tds::Param {
                        name: String::new(),
                        output: false,
                        value: match v {
                            Value::Null => ParamValue::Null,
                            Value::Bytes(b) => ParamValue::Bytes(b.clone()),
                            other => ParamValue::Text(other.text().unwrap_or_default()),
                        },
                        oid: 0,
                    })
                    .collect();
                for (k, v) in self.api_cursor(cursor, &args).await? {
                    if let Some(Some(var)) = out_vars.get(k) {
                        self.assign(var, Value::Int(v))?;
                    }
                }
                Ok(Flow::Next)
            }
            "sp_executesql" => {
                let stmt = named
                    .first()
                    .and_then(|(_, v)| v.text())
                    .unwrap_or_default();
                let decl = named.get(1).and_then(|(_, v)| v.text()).unwrap_or_default();
                let decls = parse_declarations(&decl)?;
                let mut vals = vec![ParamValue::Null; decls.len()];
                let mut position = 0;
                for (n, v) in named.iter().skip(2) {
                    let k = match n {
                        Some(n) => decls.iter().position(|d| d.0 == *n).ok_or_else(|| {
                            TsqlError::new(
                                8145,
                                format!("@{n} is not a parameter for procedure sp_executesql."),
                            )
                        })?,
                        None => {
                            position += 1;
                            position - 1
                        }
                    };
                    if k < vals.len() {
                        vals[k] = match v {
                            Value::Null => ParamValue::Null,
                            Value::Bytes(b) => ParamValue::Bytes(b.clone()),
                            other => ParamValue::Text(other.text().unwrap_or_default()),
                        };
                    }
                }
                let ctx = ParamCtx {
                    decls,
                    values: vals,
                    used: parking_lot::Mutex::new(Vec::new()),
                };
                self.nested_batch(&stmt, Some(&ctx)).await
            }
            "sp_rename" => {
                let old = catalog::argument(&named_texts, "objname", 0).unwrap_or_default().to_string();
                let new = catalog::argument(&named_texts, "newname", 1).unwrap_or_default().to_string();
                let kind = catalog::argument(&named_texts, "objtype", 2).unwrap_or_default().to_ascii_uppercase();
                if old.is_empty() || new.is_empty() {
                    return Err(TsqlError::new(
                        201,
                        format!(
                            "Procedure or function 'sp_rename' expects parameter '@{}', which was not supplied.",
                            if old.is_empty() { "objname" } else { "newname" }
                        ),
                    ));
                }
                if !matches!(kind.as_str(), "" | "OBJECT" | "COLUMN" | "INDEX") {
                    return Err(TsqlError::unsupported(format!("sp_rename of a {kind}")));
                }
                let parts: Vec<String> = lex::name_parts(&old)
                    .into_iter()
                    .map(|p| p.to_lowercase())
                    .filter(|p| p != "dbo")
                    .collect();
                if kind == "COLUMN" && parts.len() < 2 {
                    return Err(TsqlError::new(
                        15248,
                        "Either the parameter @objname is ambiguous or the claimed @objtype (COLUMN) is wrong.",
                    ));
                }
                let new = lex::encode_dots(new.trim_matches(['[', ']']).to_string());
                // The declared spellings follow the rename (`NAMES_TABLE`).
                let record = translate::rename_records(&parts, &new, &kind);
                let sql = if kind == "COLUMN" && parts.len() >= 2 {
                    format!(
                        "ALTER TABLE {} RENAME COLUMN {} TO {}",
                        ident_sql(&parts[parts.len() - 2]),
                        ident_sql(&parts[parts.len() - 1]),
                        ident_sql(&new.to_lowercase())
                    )
                } else if kind == "INDEX" && parts.len() >= 2 {
                    // Index names are stored per table (`<table>__<name>`).
                    let table = &parts[parts.len() - 2];
                    format!(
                        "ALTER INDEX {} RENAME TO {}",
                        ident_sql(&crate::sqlcompat::index_name(table, &parts[parts.len() - 1])),
                        ident_sql(&crate::sqlcompat::index_name(table, &new))
                    )
                } else if kind == "INDEX" {
                    return Err(TsqlError::syntax("sp_rename of an index needs N'table.index'"));
                } else {
                    format!(
                        "ALTER TABLE {} RENAME TO {}",
                        ident_sql(parts.last().map(String::as_str).unwrap_or("")),
                        ident_sql(&new.to_lowercase())
                    )
                };
                self.silent(&sql).await.map_err(|e| self.engine_error(&e))?;
                for r in &record {
                    // A rename of a table this protocol did not record
                    // (no names table yet) records it now.
                    let _ = self.silent_as(r, true).await;
                }
                self.names.dirty = true;
                self.statement_done(0, 0, 0);
                Ok(Flow::Next)
            }
            "sp_rdb_record_names" => {
                // The declared names a script would have recorded, for a
                // database made before they were (`names_from_script`).
                let script = values
                    .first()
                    .or_else(|| named.iter().find(|(n, _)| n.as_deref() == Some("script")).map(|(_, v)| v))
                    .and_then(|v| v.text())
                    .unwrap_or_default();
                let statements = {
                    let me = &*self;
                    me.reading(script.len(), || translate::names_from_script(&script, &Scope { s: me, params: None }))?
                };
                for sql in &statements {
                    self.silent_as(sql, true).await.map_err(|e| self.engine_error(&e))?;
                }
                self.names.dirty = true;
                let recorded = statements.iter().filter(|s| s.starts_with("INSERT INTO")).count();
                self.info_token(0, &format!("Declared names recorded from {recorded} statement(s)."));
                self.statement_done(0, 0, 0);
                Ok(Flow::Next)
            }
            // ODBC's foreign-key listing (`EXEC sp_fkeys @fktable_name = …`).
            "sp_fkeys" => {
                let args: Vec<(Option<String>, String)> = named
                    .iter()
                    .map(|(n, v)| {
                        let text = match v.text() {
                            Some(t) if !matches!(v, Value::Null) => format!("N'{}'", t.replace('\'', "''")),
                            _ => "NULL".to_string(),
                        };
                        (n.clone(), text)
                    })
                    .collect();
                let select = translate::sp_fkeys_select(&args, true);
                self.nested_batch(&select, None).await
            }
            "sp_tablecollations" | "sp_tablecollations_90" | "sp_tablecollations_100" => {
                let table = values
                    .first()
                    .and_then(|v| v.text())
                    .map(|t| {
                        // `N'.[t]'`, as SqlBulkCopy writes it with no
                        // database named: the leading dot left no name, and
                        // every bulk copy failed "Invalid object name ''".
                        let t = t.trim_start_matches('.').to_string();
                        routines::object_name_at(&lex::lex(&t).unwrap_or_default(), 0)
                            .map(|(n, _)| n)
                            .unwrap_or_default()
                    })
                    .unwrap_or_default();
                self.table_collations(&table).await
            }
            "sp_getapplock" | "sp_releaseapplock" | "applock_test" => {
                let arg = |n: &str, at: usize| -> Option<String> {
                    named
                        .iter()
                        .find(|(k, _)| k.as_deref() == Some(n))
                        .map(|(_, v)| v)
                        .or_else(|| values.get(at))
                        .and_then(|v| v.text())
                };
                let releasing = name == "sp_releaseapplock";
                let resource = arg("resource", 0).ok_or_else(|| {
                    TsqlError::new(201, &format!("Procedure or function '{name}' expects parameter '@Resource', which was not supplied."))
                })?;
                let (mode_at, owner_at) = if releasing { (usize::MAX, 1) } else { (1, 2) };
                let mode = arg("lockmode", mode_at).unwrap_or_default().to_ascii_lowercase();
                if !releasing && mode.is_empty() {
                    return Err(TsqlError::new(201, &format!("Procedure or function '{name}' expects parameter '@LockMode', which was not supplied.")));
                }
                let owner = match arg("lockowner", owner_at)
                    .unwrap_or_else(|| "Transaction".into())
                    .to_ascii_lowercase()
                    .as_str()
                {
                    "session" => super::applock::Owner::Session,
                    "transaction" => super::applock::Owner::Transaction,
                    other => {
                        return Err(TsqlError::new(
                            1222,
                            &format!("The parameter @LockOwner '{other}' is not valid."),
                        ));
                    }
                };
                if owner == super::applock::Owner::Transaction
                    && self.trancount == 0
                    && !self.in_user_block()
                {
                    return Err(TsqlError::new(
                        1223,
                        &format!(
                            "Cannot {} the application lock (Database Principal: 'public', Resource: '{resource}') because there is not a current transaction.",
                            if releasing { "release" } else { "acquire" }
                        ),
                    ));
                }
                let db = Arc::as_ptr(&self.bridge().database) as usize;
                let status = if name == "applock_test" {
                    i32::from(!super::applock::holds(db, &resource, self.conn_id))
                } else if releasing {
                    let r = super::applock::release(db, &resource, self.conn_id, owner);
                    if r < 0 {
                        return Err(TsqlError::new(
                            1223,
                            &format!("Cannot release the application lock (Database Principal: 'public', Resource: '{resource}') because it is not currently held."),
                        ));
                    }
                    r
                } else {
                    let timeout = arg("locktimeout", 3)
                        .and_then(|t| t.trim().parse::<i64>().ok())
                        .filter(|t| *t >= 0)
                        .map(|t| std::time::Duration::from_millis(t as u64));
                    let shared = matches!(mode.as_str(), "shared" | "intentshared");
                    // In short waits, between which the batch may be stopped.
                    let started = std::time::Instant::now();
                    let mut waited = false;
                    loop {
                        let slice = crate::core::cancel::SLEEP_SLICE;
                        let left = timeout.map(|t| t.saturating_sub(started.elapsed()));
                        let wait = left.map_or(slice, |l| l.min(slice));
                        let got = super::applock::get(db, &resource, self.conn_id, owner, shared, Some(wait)).await;
                        if got == -1 && left.is_none_or(|l| l > wait) {
                            waited = true;
                            self.wait_a_turn(std::time::Duration::ZERO).await?;
                            continue;
                        }
                        break if got == 0 && waited { 1 } else { got };
                    }
                };
                if let Some(var) = status_var {
                    self.assign(&var, Value::Int(status as i64))?;
                }
                self.statement_done(0, 0, 0);
                Ok(Flow::Next)
            }
            "sp_reset_connection" | "sp_set_session_context" | "sp_setapprole" => {
                self.statement_done(0, 0, 0);
                Ok(Flow::Next)
            }
            "" => Err(TsqlError::syntax("EXEC needs a procedure")),
            // The help procedures, each a query of the catalogue.
            help if catalog::help_batch(help, &named_texts).is_some() => {
                let batch = catalog::help_batch(help, &named_texts).unwrap_or_default();
                if matches!(help, "sp_help" | "sp_helpindex" | "sp_spaceused")
                    && let Some(object) = catalog::argument(&named_texts, "objname", 0)
                {
                    self.refresh_routines_for(&batch).await;
                    if !self.object_seen(&engine_key(&lex::last_name_part(object).to_lowercase())) {
                        return Err(self.no_object(object));
                    }
                }
                self.nested_batch(&batch, None).await
            }
            other => {
                let outcome = self.call_procedure(other, proc_args).await?;
                for (k, v) in outcome.outputs {
                    if let Some(Some(var)) = out_vars.get(k) {
                        self.assign(var, v)?;
                    }
                }
                if let Some(var) = status_var {
                    self.assign(&var, Value::Int(outcome.status as i64))?;
                }
                Ok(match outcome.flow {
                    Flow::Abort => Flow::Abort,
                    _ => Flow::Next,
                })
            }
        }
    }

    /// A batch inside this one (EXEC, sp_executesql): its errors are its
    /// own, and do not end the outer batch.
    async fn nested_batch(
        &mut self,
        sql: &str,
        params: Option<&ParamCtx>,
    ) -> Result<Flow, TsqlError> {
        let room = room_to_read(self.bridge.as_ref().map_or("", |b| b.database.name.as_str()), sql).await?;
        let mut tokens = self.tokens_of(sql)?;
        drop(room);
        if let Some(held) = self.held_back(sql, &mut tokens) {
            return held;
        }
        self.refresh_routines_for(sql).await;
        if let Some(r) = self.procedure_ddl(sql, &tokens).await {
            r?;
            self.statement_done(0, 0, 0);
            return Ok(Flow::Next);
        }
        let stmts = self.statements_of(&tokens)?;
        let owned = sql.to_string();
        self.scopes.push(LocalScope {
            owns_temps: true,
            ..Default::default()
        });
        // Its SET ROWCOUNT and SET NOEXEC end with it.
        let options = (self.rowcount_limit, self.noexec);
        let r = self.run_list(&owned, &stmts, params).await;
        (self.rowcount_limit, self.noexec) = options;
        self.end_scope().await;
        match r {
            Ok(Ok(Flow::Return)) | Ok(Ok(Flow::Next)) => Ok(Flow::Next),
            Ok(Ok(Flow::Abort)) => Ok(Flow::Abort),
            Ok(Ok(other)) => Ok(other),
            Ok(Err(e)) => Err(e),
            Err(e) => Err(TsqlError::new(50000, e.to_string())),
        }
    }

    // -----------------------------------------------------------------------
    // RPC
    // -----------------------------------------------------------------------

    async fn rpc(&mut self, message: &Message) -> io::Result<()> {
        let mut r = Reader::new(&message.payload);
        if message.payload.len() >= 4 {
            let total = u32::from_le_bytes(message.payload[0..4].try_into().unwrap()) as usize;
            if total >= 22 && total <= message.payload.len() {
                tds::all_headers(&mut r)?;
            }
        }
        self.in_rpc = true;
        loop {
            let name_len = r.u16()?;
            let proc_name = if name_len == 0xffff {
                match r.u16()? {
                    10 => "sp_executesql".to_string(),
                    11 => "sp_prepare".to_string(),
                    12 => "sp_execute".to_string(),
                    13 => "sp_prepexec".to_string(),
                    14 => "sp_prepexecrpc".to_string(),
                    15 => "sp_unprepare".to_string(),
                    1 => "sp_cursor".to_string(),
                    2 => "sp_cursoropen".to_string(),
                    3 => "sp_cursorprepare".to_string(),
                    4 => "sp_cursorexecute".to_string(),
                    5 => "sp_cursorprepexec".to_string(),
                    6 => "sp_cursorunprepare".to_string(),
                    7 => "sp_cursorfetch".to_string(),
                    8 => "sp_cursoroption".to_string(),
                    9 => "sp_cursorclose".to_string(),
                    other => format!("sp_{other}"),
                }
            } else {
                r.utf16(name_len as usize)?.to_lowercase()
            };
            let _flags = r.u16()?;
            let params = match tds::read_params(&mut r) {
                Ok(p) => p,
                Err(e) => {
                    self.error_token(&TsqlError::new(8016, format!("The incoming tabular data stream (TDS) remote procedure call (RPC) protocol stream is incorrect: {e}")));
                    tds::done(
                        self.wire.reply(),
                        tds::TOKEN_DONEPROC,
                        tds::DONE_ERROR,
                        0,
                        0,
                    );
                    self.in_rpc = false;
                    return Ok(());
                }
            };
            let more = r.remaining() > 0 && matches!(r.buf[r.pos], 0x80 | 0xff);
            self.rpc_outputs.clear();
            let whole = self.begin_whole();
            if whole {
                self.bridge().doing(format!("EXEC {proc_name}").as_bytes());
            }
            self.ensure_names().await;
            let called = self.call(&proc_name, params).await;
            if whole {
                self.bridge().end_whole();
            }
            let (status, failed) = called?;
            tds::return_status(self.wire.reply(), status);
            for (ordinal, name, oid, value) in std::mem::take(&mut self.rpc_outputs) {
                let bytes = match value {
                    Value::Null => None,
                    Value::Bytes(b) => Some(b),
                    other => other.text().map(String::into_bytes),
                };
                let mut frame = self.wire.frame();
                tds::return_value(self.wire.reply(), ordinal, &name, oid, bytes.as_deref(), &mut frame);
                self.wire.commit(frame);
            }
            // Cancelled: the calls after it in the message do not run.
            let more = more && !self.wire.attention_buffered();
            let mut done = if failed { tds::DONE_ERROR } else { 0 };
            if more {
                done |= tds::DONE_MORE;
            }
            if self.trancount > 0 {
                done |= tds::DONE_INXACT;
            }
            tds::done(self.wire.reply(), tds::TOKEN_DONEPROC, done, 0, 0);
            if !more {
                break;
            }
            r.pos += 1;
        }
        self.in_rpc = false;
        self.last_done = None;
        Ok(())
    }

    /// One RPC call; its return status.
    async fn call(&mut self, name: &str, params: Vec<tds::Param>) -> io::Result<(i32, bool)> {
        let text = |p: Option<&tds::Param>| match p.map(|p| &p.value) {
            Some(ParamValue::Text(t)) => t.clone(),
            Some(ParamValue::Bytes(b)) => String::from_utf8_lossy(b).into_owned(),
            _ => String::new(),
        };
        let int = |p: Option<&tds::Param>| match p.map(|p| &p.value) {
            Some(ParamValue::Text(t)) => t.parse::<i32>().ok(),
            _ => None,
        };
        let failed_before = self.error_number;
        self.error_number = 0;
        let mut proc_status = None;
        let result: Result<(), TsqlError> = match name {
            "sp_executesql" => {
                let sql = text(params.first());
                let decl = text(params.get(1));
                match parse_declarations(&decl) {
                    Ok(decls) => {
                        let values = bind_values(&decls, &params[2.min(params.len())..]);
                        self.run_rpc_batch(&sql, decls, values).await?
                    }
                    Err(e) => Err(e),
                }
            }
            "sp_prepare" | "sp_prepexec" => {
                let decl = text(params.get(1));
                let sql = text(params.get(2));
                // A handle handed in is one this statement replaces: a driver
                // sends it instead of an sp_unprepare.
                if let Some(old) = int(params.first()) {
                    self.prepared.remove(&old);
                }
                let read = parse_declarations(&decl).and_then(|decls| {
                    let (shared, kept) = self.kept_statement(&sql, decl.len(), decls.len())?;
                    Ok((decls, shared, kept))
                });
                match read {
                    Ok((decls, shared, kept)) => {
                        let handle = self.next_handle;
                        self.next_handle += 1;
                        self.prepared.insert(
                            handle,
                            Prepared {
                                sql: shared,
                                decls: decls.clone(),
                                _kept: kept,
                            },
                        );
                        let r = if name == "sp_prepexec" {
                            let values = bind_values(&decls, &params[3.min(params.len())..]);
                            self.run_rpc_batch(&sql, decls, values).await?
                        } else {
                            Ok(())
                        };
                        tds::return_value_int(
                            self.wire.reply(),
                            0,
                            params.first().map(|p| p.name.as_str()).unwrap_or("@handle"),
                            handle,
                        );
                        r
                    }
                    Err(e) => Err(e),
                }
            }
            "sp_execute" => {
                match int(params.first()).and_then(|h| self.prepared.get(&h).cloned()) {
                    Some(p) => {
                        let values = bind_values(&p.decls, &params[1.min(params.len())..]);
                        self.run_rpc_batch(&p.sql, p.decls, values).await?
                    }
                    None => Err(TsqlError::new(
                        8179,
                        "Could not find prepared statement with handle.",
                    )),
                }
            }
            "sp_unprepare" => {
                if let Some(h) = int(params.first()) {
                    self.prepared.remove(&h);
                }
                Ok(())
            }
            "sp_reset_connection" => {
                self.reset(false).await;
                Ok(())
            }
            // A procedure called under SHOWPLAN, NOEXEC or PARSEONLY.
            _ if self.holds_back() => Ok(()),
            cursor if cursor.starts_with("sp_cursor") => match self.api_cursor(cursor, &params).await {
                Ok(outputs) => {
                    for (k, v) in outputs {
                        if let Some(p) = params.get(k).filter(|p| p.output) {
                            self.rpc_outputs.push((k as u16, p.name.clone(), 23, Value::Int(v)));
                        }
                    }
                    Ok(())
                }
                Err(e) => Err(e),
            },
            other if !["sp_", "xp_"].iter().any(|p| procedure_name(other).starts_with(p)) => {
                let other = procedure_name(other);
                let other = other.as_str();
                let args = params
                    .iter()
                    .map(|p| ProcArg {
                        name: (!p.name.is_empty())
                            .then(|| p.name.trim_start_matches('@').to_lowercase()),
                        value: Some(match &p.value {
                            ParamValue::Null => Value::Null,
                            ParamValue::Text(t) => value_of(p.oid, Some(t.clone())),
                            ParamValue::Bytes(b) => Value::Bytes(b.clone()),
                        }),
                        output: p.output,
                    })
                    .collect();
                match self.call_procedure(other, args).await {
                    Ok(outcome) => {
                        proc_status = Some(outcome.status);
                        for (k, v) in outcome.outputs {
                            let p = &params[k];
                            self.rpc_outputs.push((k as u16, p.name.clone(), p.oid, v));
                        }
                        Ok(())
                    }
                    Err(e) => Err(e),
                }
            }
            other => {
                // A system procedure by name, run as EXEC would.
                let mut tokens = vec![Token::word("EXEC"), Token::word(&procedure_name(other))];
                for (k, p) in params.iter().enumerate() {
                    if k > 0 {
                        tokens.push(Token::op(","));
                    }
                    if !p.name.is_empty() {
                        tokens.push(Token::new(Tok::UserVar(
                            p.name.trim_start_matches('@').to_lowercase(),
                        )));
                        tokens.push(Token::op("="));
                    }
                    tokens.push(match &p.value {
                        ParamValue::Null => Token::word("NULL"),
                        ParamValue::Text(t) => Token::new(Tok::Str(t.clone().into_bytes())),
                        ParamValue::Bytes(b) => Token::new(Tok::Hex(b.clone())),
                    });
                }
                self.exec_statement(&tokens, None).await.map(|_| ())
            }
        };
        if let Err(e) = result {
            self.error_token(&e);
            self.statement_done(tds::DONE_ERROR, 0, 0);
        }
        let failed = self.error_number != 0;
        let status = match proc_status {
            Some(s) => s,
            None if failed => 1,
            None => 0,
        };
        if self.error_number == 0 {
            self.error_number = failed_before.min(0);
        }
        Ok((status, failed))
    }

    async fn run_rpc_batch(
        &mut self,
        sql: &str,
        decls: Vec<Decl>,
        values: Vec<ParamValue>,
    ) -> io::Result<Result<(), TsqlError>> {
        let ctx = ParamCtx {
            decls,
            values,
            used: parking_lot::Mutex::new(Vec::new()),
        };
        let room = match room_to_read(self.bridge.as_ref().map_or("", |b| b.database.name.as_str()), sql).await {
            Ok(room) => room,
            Err(e) => return Ok(Err(e)),
        };
        let mut tokens = match self.tokens_of(sql) {
            Ok(t) => t,
            Err(e) => return Ok(Err(e)),
        };
        drop(room);
        if let Some(held) = self.held_back(sql, &mut tokens) {
            return Ok(held.map(|_| ()));
        }
        self.refresh_routines_for(sql).await;
        if let Some(r) = self.procedure_ddl(sql, &tokens).await {
            if r.is_ok() {
                self.statement_done(0, 0, 0);
            }
            return Ok(r);
        }
        let stmts = match self.statements_of(&tokens) {
            Ok(s) => s,
            Err(e) => return Ok(Err(e)),
        };
        self.scopes.push(LocalScope {
            owns_temps: true,
            ..Default::default()
        });
        let options = (self.rowcount_limit, self.noexec);
        self.outermost = true;
        let r = self.run_list(sql, &stmts, Some(&ctx)).await;
        (self.rowcount_limit, self.noexec) = options;
        self.end_scope().await;
        match r? {
            Ok(_) => Ok(Ok(())),
            Err(e) => Ok(Err(e)),
        }
    }

    // -----------------------------------------------------------------------
    // Transaction manager requests
    // -----------------------------------------------------------------------

    async fn transaction_manager(&mut self, message: &Message) -> io::Result<()> {
        let mut r = Reader::new(&message.payload);
        tds::all_headers(&mut r)?;
        let request = r.u16()?;
        let result: Result<(), TsqlError> = match request {
            5 => {
                let isolation = r.u8().unwrap_or(0);
                let _name = r.b_varchar().unwrap_or_default();
                self.begin(isolation_words(isolation)).await
            }
            7 | 8 => {
                let name = r.b_varchar().unwrap_or_default();
                let flags = r.u8().unwrap_or(0);
                let mut res = if request == 7 {
                    // A TM commit ends the transaction whatever its nesting.
                    self.trancount = self.trancount.min(1);
                    self.commit().await
                } else {
                    self.rollback(if name.is_empty() { None } else { Some(&name) })
                        .await
                };
                if res.is_ok() && flags & 0x01 != 0 {
                    let isolation = r.u8().unwrap_or(0);
                    let _ = r.b_varchar();
                    res = self.begin(isolation_words(isolation)).await;
                }
                res
            }
            9 => {
                let name = r.b_varchar().unwrap_or_default().to_lowercase();
                let res = self
                    .silent(&format!("SAVEPOINT {}", ident_sql(&name)))
                    .await
                    .map_err(|e| self.engine_error(&e));
                if res.is_ok() {
                    self.savepoints.push(name);
                }
                res.map(|_| ())
            }
            other => Err(TsqlError::unsupported(format!(
                "transaction manager request {other}"
            ))),
        };
        let status = match result {
            Ok(()) => 0,
            Err(e) => {
                self.error_token(&e);
                tds::DONE_ERROR
            }
        };
        tds::done(self.wire.reply(), tds::TOKEN_DONE, status, 0, 0);
        Ok(())
    }
}

/// The `#table` a statement makes (`CREATE TABLE #t`, `SELECT … INTO #t`).
fn temp_table_made(tokens: &[Token]) -> Option<String> {
    let name_at = |i: usize| match tokens.get(i).map(|t| &t.tok) {
        Some(Tok::Quoted(q)) if q.starts_with(crate::sqlcompat::TEMP_PREFIX) => Some(q.clone()),
        _ => None,
    };
    if kw(tokens, 0, "CREATE") && kw(tokens, 1, "TABLE") {
        return name_at(2);
    }
    if kw(tokens, 0, "SELECT") {
        if let Some(into) = find_top(tokens, 1, &["INTO"]) {
            return name_at(into + 1);
        }
    }
    None
}

/// A procedure's name as an RPC request gives it (`dbo.p`, `[db].[dbo].[p]`):
/// its last part, lower case.
fn procedure_name(raw: &str) -> String {
    lex::lex(raw)
        .ok()
        .and_then(|t| routines::object_name_at(&t, 0).map(|(n, _)| n))
        .unwrap_or_else(|| raw.to_lowercase())
}

const ROUTINE_SAVEPOINT: &str = "rdb_tds_routine";

/// Procedures, table variables, cursors and the scopes they live in.
impl Session {
    fn note_temp(&mut self, name: String) {
        // A `##table` is every connection's and outlives the scope that made
        // it, as in SQL Server (until its session ends): dropped with the
        // `sp_executesql` that ran `SELECT … INTO ##t`, the next statement
        // found no table (Directus's column inspection over SQL Server, 208).
        let global = name.starts_with(&format!("{}tds_global_", crate::sqlcompat::TEMP_PREFIX));
        if let Some(scope) = self.scopes.last_mut()
            && scope.owns_temps
            && !global
        {
            scope.drop.push(name);
        }
    }

    /// Ends the innermost scope: its local cursors, table variables and the
    /// `#tables` it owns go.
    async fn end_scope(&mut self) {
        let Some(scope) = self.scopes.pop() else {
            return;
        };
        for c in scope.local_cursors {
            self.cursors.remove(&c);
        }
        // Dropped when the batch was stopped too: no part of it any more.
        if !scope.drop.is_empty() {
            let _ = self.bridge().over();
        }
        for t in scope.drop {
            match self.silent_guarded(&format!("DROP TABLE IF EXISTS {}", ident_sql(&t))).await {
                Ok(_) => {
                    if let Some(b) = &self.bridge {
                        self.made.forget(b, &t);
                    }
                }
                // A cancel came while it was dropped: it goes with the
                // connection.
                Err(e) => log::debug!("dropping {t} at the end of its scope: {}", e.message),
            }
        }
    }

    /// The table a `#table` (`##table`: every connection's) is kept in.
    fn temp_name(&self, name: &str) -> String {
        let name = name.to_lowercase();
        match name.strip_prefix("##") {
            Some(global) => format!("{}tds_global_{global}", crate::sqlcompat::TEMP_PREFIX),
            None => format!("{}{}", self.temp_prefix, name.trim_start_matches('#')),
        }
    }

    /// The statement with each `#table` and table variable named as the
    /// table that holds it; `None` when it names none.
    fn bind_names(&self, tokens: &[Token]) -> Option<Vec<Token>> {
        let empty = HashMap::new();
        let vars = self.scopes.last().map(|s| &s.table_vars).unwrap_or(&empty);
        let mut hit = false;
        let out = tokens
            .iter()
            .enumerate()
            .map(|(k, t)| {
                let name = match &t.tok {
                    Tok::UserVar(n)
                        if vars.contains_key(n)
                            && !kw(tokens, k + 1, "TABLE")
                            && !(kw(tokens, k + 1, "AS") && kw(tokens, k + 2, "TABLE")) =>
                    {
                        vars[n].clone()
                    }
                    Tok::Quoted(q) if q.starts_with('#') => self.temp_name(q),
                    _ => return t.clone(),
                };
                hit = true;
                Token {
                    tok: Tok::Quoted(name),
                    space: t.space,
                    span: t.span,
                    national: false,
                }
            })
            .collect();
        hit.then_some(out)
    }

    /// `KILL n`: ends the session `sys.dm_exec_sessions` lists as `n`, of
    /// any protocol, as `pg_terminate_backend` does.
    fn kill(&mut self, tokens: &[Token]) -> Result<Flow, TsqlError> {
        let id = match tokens.get(1).map(|t| &t.tok) {
            Some(Tok::Num(n)) if tokens.len() == 2 => n.parse::<i32>().ok(),
            _ => None,
        };
        let Some(id) = id else {
            return Err(TsqlError::unsupported("KILL with anything but a session id"));
        };
        if self.trancount > 0 {
            return Err(TsqlError::new(6115, "KILL command cannot be used inside user transactions."));
        }
        let own = self.bridge().pid;
        let database = self.bridge().database_name.clone();
        let me = crate::core::policy_hooks::SessionContext {
            role: &self.login.user,
            database: &database,
            protocol: "tds",
            superuser: self.login.superuser,
        };
        // The numbers shown are the process ids cut to a smallint: two
        // sessions may share one, and then neither is guessed at. A session
        // of a database this one is not told of is no session.
        let named: Vec<(i32, bool)> = crate::core::cancel::activities()
            .into_iter()
            .filter(|(pid, a)| (*pid & 0x7fff == id || *pid == id) && a.state != "starting")
            .filter_map(|(pid, a)| {
                let may = pid == own || crate::pgwire::proxied::reaches(&me, &a.user, &a.database);
                let told = may || crate::core::policy_hooks::tenancy().may_see_database(&me, &a.database);
                told.then_some((pid, may))
            })
            .collect();
        let unknown = || TsqlError::new(6106, format!("Process ID {id} is not an active process ID."));
        let pid = match named.as_slice() {
            [] => return Err(unknown()),
            [(pid, _)] if *pid == own => {
                return Err(TsqlError::new(6104, "Cannot use KILL to kill your own process."));
            }
            [(pid, true)] => *pid,
            [_] => {
                return Err(TsqlError {
                    class: 14,
                    ..TsqlError::new(6102, "User does not have permission to use the KILL statement.")
                });
            }
            _ => {
                return Err(TsqlError::new(
                    50000,
                    format!("Session id {id} stands for more than one session: end it with pg_terminate_backend(pid)"),
                ));
            }
        };
        let target = crate::core::cancel::session_by_pid(pid).filter(|s| !s.is_terminated()).ok_or_else(unknown)?;
        log::info!("session {pid} ended by {}@{database}", me.role);
        target.terminate();
        self.statement_done(0, 0, 0);
        Ok(Flow::Next)
    }

    /// Drops the connection's `#tables` at its reset. One that another
    /// session holds is dropped later, one in a transaction that goes on is
    /// dropped again after it; their names are not this connection's any
    /// more.
    async fn drop_temps(&mut self) {
        if self.made.is_empty() {
            return;
        }
        let mut made = std::mem::take(&mut self.made);
        let bridge = self.bridge();
        made.drop_on(bridge).await;
        if made.is_empty() {
            return;
        }
        if bridge.in_block() {
            self.made = made;
        } else {
            drop(self.later().drop_all(made));
        }
        self.temp_prefix = crate::sqlcompat::temp_table_prefix("tds", crate::sqlcompat::next_connection_id());
    }

    fn later(&self) -> Later {
        Later {
            catalog: self.shared.catalog.clone(),
            login: self.login.clone(),
            limits: self.shared.config.limits,
            port: Some("tds"),
            stopping: self.shared.stopping.subscribe(),
        }
    }

    /// Translates T-SQL and runs it without answering the client.
    async fn run_quietly(&mut self, tokens: Vec<Token>) -> Result<(), TsqlError> {
        let forward = self.translated(tokens, None, |t, env| translate::translate("", t, env))?;
        for sql in forward.statements {
            self.silent_guarded(&sql)
                .await
                .map_err(|e| self.engine_error(&e))?;
        }
        Ok(())
    }

    /// A statement that, inside a transaction, must not fail it: run under a
    /// savepoint.
    async fn silent_guarded(&mut self, sql: &str) -> Result<String, PgNotice> {
        let guard = self.bridge().in_block();
        if guard {
            self.silent(&format!("SAVEPOINT {ROUTINE_SAVEPOINT}"))
                .await?;
        }
        let r = self.silent(sql).await;
        if guard {
            if r.is_err() {
                let _ = self
                    .silent(&format!("ROLLBACK TO SAVEPOINT {ROUTINE_SAVEPOINT}"))
                    .await;
            }
            let _ = self
                .silent(&format!("RELEASE SAVEPOINT {ROUTINE_SAVEPOINT}"))
                .await;
        }
        r
    }

    /// [`Self::silent_guarded`] for this front end's own statement on its
    /// catalogue ([`Self::silent_as`]).
    async fn system_guarded(&mut self, sql: &str) -> Result<String, PgNotice> {
        let guard = self.bridge().in_block();
        if guard {
            self.silent(&format!("SAVEPOINT {ROUTINE_SAVEPOINT}"))
                .await?;
        }
        let r = self.silent_as(sql, true).await;
        if guard {
            if r.is_err() {
                let _ = self
                    .silent(&format!("ROLLBACK TO SAVEPOINT {ROUTINE_SAVEPOINT}"))
                    .await;
            }
            let _ = self
                .silent(&format!("RELEASE SAVEPOINT {ROUTINE_SAVEPOINT}"))
                .await;
        }
        r
    }

    /// A savepoint-guarded query (as [`Self::silent_guarded`]) for this front end's own read or write of its
    /// catalogue ([`Self::silent_as`]): its values written into `sql`.
    async fn system_fetch_guarded(
        &mut self,
        sql: &str,
    ) -> Result<(Vec<u32>, Vec<Vec<Option<String>>>), PgNotice> {
        let guard = self.bridge().in_block();
        if guard {
            self.silent(&format!("SAVEPOINT {ROUTINE_SAVEPOINT}"))
                .await?;
        }
        let r = self
            .query_bound_as(sql, &[], true)
            .await
            .map(|(fields, rows, _)| (fields.iter().map(|f| f.type_oid).collect(), rows));
        if guard {
            if r.is_err() {
                let _ = self
                    .silent(&format!("ROLLBACK TO SAVEPOINT {ROUTINE_SAVEPOINT}"))
                    .await;
            }
            let _ = self
                .silent(&format!("RELEASE SAVEPOINT {ROUTINE_SAVEPOINT}"))
                .await;
        }
        r
    }

    // -- table variables ----------------------------------------------------

    async fn declare_table_var(&mut self, tokens: &[Token]) -> Result<Flow, TsqlError> {
        let Some(Tok::UserVar(name)) = tokens.get(1).map(|t| &t.tok) else {
            return Err(TsqlError::syntax("DECLARE @table TABLE (…) was expected"));
        };
        let name = name.clone();
        let table_at = if kw(tokens, 2, "TABLE") { 2 } else { 3 };
        if self.scopes.is_empty() {
            self.scopes.push(LocalScope::default());
        }
        // Declared once: a DECLARE inside a loop does not make it again.
        if self
            .scopes
            .last()
            .is_some_and(|s| s.table_vars.contains_key(&name))
        {
            return Ok(Flow::Next);
        }
        if !tokens.get(table_at + 1).is_some_and(|t| t.is_op("(")) {
            return Err(TsqlError::syntax("a table variable needs a column list"));
        }
        self.temp_seq += 1;
        let table = self.temp_name(&format!("#tv{}_{}", self.temp_seq, name));
        let mut create = vec![
            Token::word("CREATE"),
            Token::word("TABLE"),
            Token::new(Tok::Quoted(table.clone())),
        ];
        create.extend(tokens[table_at + 1..].iter().cloned());
        let noted = self.bridge.as_ref().is_some_and(|b| self.made.will_make(b, &table));
        if let Err(e) = self.run_quietly(create).await {
            if noted && let Some(b) = &self.bridge {
                self.made.forget(b, &table);
            }
            return Err(e);
        }
        let scope = self.scopes.last_mut().expect("a scope");
        scope.table_vars.insert(name, table.clone());
        scope.drop.push(table);
        Ok(Flow::Next)
    }

    // -- cursors ------------------------------------------------------------

    fn declare_cursor(&mut self, decl: routines::CursorDecl) -> Result<Flow, TsqlError> {
        if self.cursors.contains_key(&decl.name) {
            return Err(TsqlError::new(
                16915,
                format!("A cursor with the name '{}' already exists.", decl.name),
            ));
        }
        if decl.local {
            if let Some(scope) = self.scopes.last_mut() {
                scope.local_cursors.push(decl.name.clone());
            }
        }
        self.cursors.insert(
            decl.name,
            Cursor {
                select: decl.select,
                scroll: decl.scroll,
                open: None,
            },
        );
        Ok(Flow::Next)
    }

    async fn cursor_statement(
        &mut self,
        head: &str,
        tokens: &[Token],
        params: Option<&ParamCtx>,
    ) -> Result<Flow, TsqlError> {
        let mut k = 1;
        let mut how = "NEXT".to_string();
        let mut n = 0i64;
        if head == "FETCH" {
            if let Some(w) = tokens.get(k).and_then(|t| t.upper()) {
                if matches!(
                    w.as_str(),
                    "NEXT" | "PRIOR" | "FIRST" | "LAST" | "ABSOLUTE" | "RELATIVE"
                ) {
                    how = w;
                    k += 1;
                    if how == "ABSOLUTE" || how == "RELATIVE" {
                        let end = (k..tokens.len())
                            .find(|&j| kw(tokens, j, "FROM"))
                            .unwrap_or(tokens.len());
                        n = self
                            .evaluate(&tokens[k..end], params)
                            .await?
                            .text()
                            .and_then(|t| t.trim().parse::<f64>().ok())
                            .unwrap_or(0.0) as i64;
                        k = end;
                    }
                }
            }
            if kw(tokens, k, "FROM") {
                k += 1;
            }
        }
        if kw(tokens, k, "GLOBAL") {
            k += 1;
        }
        let name = tokens
            .get(k)
            .and_then(|t| t.ident())
            .map(str::to_lowercase)
            .ok_or_else(|| TsqlError::syntax(format!("{head} needs a cursor name")))?;
        k += 1;
        let missing = || {
            TsqlError::new(
                16916,
                format!("A cursor with the name '{name}' does not exist."),
            )
        };
        let not_open = || TsqlError::new(16917, "Cursor is not open.");
        match head {
            "OPEN" => {
                let cursor = self.cursors.get(&name).ok_or_else(missing)?;
                if cursor.open.is_some() {
                    return Err(TsqlError::new(16905, "The cursor is already open."));
                }
                let select = cursor.select.clone();
                let select = self.bind_names(&select).unwrap_or(select);
                if let Some(p) = params {
                    p.used.lock().clear();
                }
                let forward = self.translated(select, params, |t, env| translate::translate("", t, env))?;
                let sql = forward
                    .statements
                    .last()
                    .cloned()
                    .ok_or_else(|| TsqlError::syntax("a cursor needs a query"))?;
                let bound = bound_values(params);
                let (fields, mut rows) = self
                    .fetch_fields(&sql, &bound)
                    .await
                    .map_err(|e| self.engine_error(&e))?;
                if let Some(limit) = self.rowcount_limit {
                    rows.truncate(limit.min(usize::MAX as u64) as usize);
                }
                if let Some(c) = self.cursors.get_mut(&name) {
                    c.open = Some(CursorRows {
                        fields,
                        rows,
                        pos: -1,
                    });
                }
            }
            "CLOSE" => {
                let cursor = self.cursors.get_mut(&name).ok_or_else(missing)?;
                cursor.open.take().ok_or_else(not_open)?;
            }
            "DEALLOCATE" => {
                self.cursors.remove(&name).ok_or_else(missing)?;
                for scope in &mut self.scopes {
                    scope.local_cursors.retain(|c| *c != name);
                }
            }
            _ => {
                let mut into = Vec::new();
                if kw(tokens, k, "INTO") {
                    for part in split_commas(&tokens[k + 1..]) {
                        match part.as_slice() {
                            [t] => match &t.tok {
                                Tok::UserVar(v) => into.push(v.clone()),
                                _ => return Err(TsqlError::syntax("FETCH … INTO takes variables")),
                            },
                            _ => return Err(TsqlError::syntax("FETCH … INTO takes variables")),
                        }
                    }
                } else if k < tokens.len() {
                    return Err(TsqlError::syntax(format!(
                        "Incorrect syntax near '{}'.",
                        crate::sqlcompat::render_text(&tokens[k..k + 1])
                    )));
                }
                let cursor = self.cursors.get_mut(&name).ok_or_else(missing)?;
                if how != "NEXT" && !cursor.scroll {
                    return Err(TsqlError::new(
                        16911,
                        format!(
                            "fetch: The fetch type {how} cannot be used with forward only cursors."
                        ),
                    ));
                }
                let open = cursor.open.as_mut().ok_or_else(not_open)?;
                let len = open.rows.len() as i64;
                open.pos = routines::fetch_target(open.pos, len, &how, n);
                let row =
                    (open.pos >= 0 && open.pos < len).then(|| open.rows[open.pos as usize].clone());
                let fields = open.fields.clone();
                self.fetch_status = if row.is_some() { 0 } else { -1 };
                if into.is_empty() {
                    self.send_rows(&fields, row.into_iter().collect());
                    return Ok(Flow::Next);
                }
                if into.len() != fields.len() {
                    return Err(TsqlError::new(
                        16924,
                        "Cursorfetch: The number of variables declared in the INTO list must match that of selected columns.",
                    ));
                }
                if let Some(row) = row {
                    for (j, var) in into.iter().enumerate() {
                        let v = value_of(fields[j].type_oid, row[j].clone());
                        self.assign(var, v)?;
                    }
                }
            }
        }
        self.statement_done(0, 0, 0);
        Ok(Flow::Next)
    }

    /// Rows held here (a cursor's), sent as a result.
    fn send_rows(&mut self, fields: &[PgField], rows: Vec<Vec<Option<String>>>) {
        let cols: Vec<Column> = fields
            .iter()
            .enumerate()
            .map(|(k, f)| Column {
                name: f.name.clone(),
                ty: tds::column_type(f.type_oid, f.type_modifier).unwrap_or_else(|| {
                    let (mut int, mut frac) = (1usize, 0usize);
                    for r in &rows {
                        if let Some(Some(v)) = r.get(k) {
                            let (i, f) = tds::decimal_shape(v);
                            int = int.max(i);
                            frac = frac.max(f);
                        }
                    }
                    let frac = frac.min(38 - int.min(38));
                    ColType::Decimal {
                        precision: (int + frac).clamp(1, 38) as u8,
                        scale: frac as u8,
                    }
                }),
                oid: f.type_oid,
                identity: false,
            })
            .collect();
        tds::col_metadata(self.wire.reply(), &cols);
        for r in &rows {
            let mut frame = self.wire.frame();
            let mut written = true;
            let out = self.wire.reply();
            let at = out.len();
            out.push(0xd1);
            for (k, cell) in r.iter().enumerate() {
                let ty = cols
                    .get(k)
                    .map(|c| c.ty.clone())
                    .unwrap_or(ColType::NVarChar(None));
                if tds::put_value(out, &ty, cell.as_deref().map(str::as_bytes), &mut frame).is_err() {
                    out.truncate(at);
                    written = false;
                    break;
                }
            }
            if written {
                self.wire.commit(frame);
            }
        }
        self.rowcount = rows.len() as i64;
        self.statement_done(
            if self.nocount { 0 } else { tds::DONE_COUNT },
            0xc1,
            rows.len() as u64,
        );
    }

    // -- procedures ---------------------------------------------------------

    fn has_routine_table(&self) -> bool {
        self.bridge
            .as_ref()
            .is_some_and(|b| b.database.has_table(routines::ROUTINE_TABLE))
    }

    /// Reads the procedures when a batch looks at the catalogue (OBJECT_ID,
    /// sys.procedures, …), for the translation to see them.
    async fn refresh_routines_for(&mut self, text: &str) {
        let lower = text.to_ascii_lowercase();
        self.extras_wants = Wants::of(&lower);
        self.read_extras().await;
        let looks = [
            "object_id",
            "object_name",
            "procedures",
            "routines",
            "objects",
            "sql_modules",
            "object_definition",
            "parameters",
            "syscomments",
            "sp_help",
            "xp_",
        ]
        .iter()
        .any(|w| lower.contains(w));
        if !looks {
            return;
        }
        let mut found = Vec::new();
        if self.has_routine_table() {
            if let Ok((_, rows)) = self
                .system_fetch_guarded(
                    "SELECT name, definition FROM __rdb_routines WHERE dialect = 'tsql' ORDER BY name",
                )
                .await
            {
                found = rows
                    .into_iter()
                    .filter_map(|r| {
                        let mut r = r.into_iter();
                        Some((r.next()??, r.next()??))
                    })
                    .collect();
            }
        }
        self.routine_cache = Some(found);
    }

    /// Fills [`Self::extras`] with what the batch asks of the catalogue
    /// besides the tables, as far as the login may see it: a superuser all; a
    /// plain role the objects it holds a permission on, the definitions of
    /// its own, itself with its roles, and its own user's sessions.
    async fn read_extras(&mut self) {
        let wants = self.extras_wants;
        self.extras_stale = false;
        if !wants.any {
            if self.extras.visible.is_some() || !self.extras.views.is_empty() || self.extras.superuser {
                self.extras = Extras::default();
            }
            return;
        }
        use crate::core::rql::privileges;
        const PRIVILEGES: [&str; 5] = ["SELECT", "INSERT", "UPDATE", "DELETE", "REFERENCES"];
        let superuser = self.login.superuser;
        let user = self.login.user.clone();
        let database = self.bridge().database.clone();
        let mut x = Extras { superuser, ..Extras::default() };
        let acl = if superuser && !wants.roles { None } else { privileges::load_settled(&database, None).await.ok() };
        let acl: &[privileges::AclRow] = acl.as_ref().map(|a| a.as_slice()).unwrap_or(&[]);
        let acting = privileges::roles_of(acl, &user);
        let mine = |role: &str| acting.iter().any(|a| a == role);
        if !superuser {
            let owned: std::collections::HashSet<String> =
                acl.iter().filter(|r| r.privilege == "OWNER" && mine(&r.grantee)).map(|r| r.relation.clone()).collect();
            // As `privileges::allows`: a relation nobody owns is only a
            // superuser's.
            let has_owner: std::collections::HashSet<&str> =
                acl.iter().filter(|r| r.privilege == "OWNER").map(|r| r.relation.as_str()).collect();
            let mut visible = owned.clone();
            visible.extend(
                acl.iter()
                    .filter(|r| PRIVILEGES.contains(&r.privilege.as_str()) && (r.grantee == "public" || mine(&r.grantee)))
                    .filter(|r| has_owner.contains(r.relation.as_str()))
                    .map(|r| r.relation.clone()),
            );
            x.visible = Some(visible);
            x.defined = Some(owned);
        }
        if wants.views && database.has_table(crate::core::rql::views::VIEW_TABLE) {
            self.read_views(&database, &mut x, wants.columns).await;
        }
        if wants.roles {
            let known = crate::auth::all_roles(&database).await;
            x.roles = known
                .iter()
                .filter(|r| superuser || mine(&r.name))
                .map(|r| catalog::RoleInfo { name: r.name.clone(), login: r.can_login, superuser: r.is_superuser })
                .collect();
            if !x.roles.iter().any(|r| r.name == user) {
                x.roles.push(catalog::RoleInfo { name: user.clone(), login: true, superuser });
            }
            x.members = acl
                .iter()
                .filter(|r| r.privilege == "MEMBER" && (superuser || mine(&r.grantee)))
                .filter_map(|r| Some((r.relation.strip_prefix("@role:")?.to_string(), r.grantee.clone())))
                .collect();
            x.permissions = acl
                .iter()
                .filter(|r| database.has_table(&r.relation) || database.views.contains(&r.relation))
                .filter(|r| r.privilege != "OWNER" && privileges::gives_up(r).is_none())
                .filter(|r| superuser || r.grantee == "public" || mine(&r.grantee) || x.defines(&r.relation))
                .map(|r| catalog::Permission {
                    relation: r.relation.clone(),
                    grantee: r.grantee.clone(),
                    grantor: r.grantor.clone(),
                    privilege: r.privilege.clone(),
                    grantable: r.grantable,
                })
                .collect();
        }
        if wants.sessions {
            let own = self.bridge().pid;
            // Beside a superuser's view of all: its own user's, which `KILL`
            // takes from it.
            let here = self.bridge().database_name.clone();
            let reaches = |a: &crate::core::cancel::Activity| {
                let me = crate::core::policy_hooks::SessionContext {
                    role: &self.login.user,
                    database: &here,
                    protocol: "tds",
                    superuser: self.login.superuser,
                };
                crate::pgwire::proxied::reaches(&me, &a.user, &a.database)
            };
            let (host, app, peer) = (self.host.clone(), self.app.clone(), self.peer.parse::<std::net::SocketAddr>().ok());
            // It is `active` all through its batch, which says nothing of a
            // transaction.
            let open = self.trancount > 0 || self.in_user_block();
            x.sessions = crate::core::cancel::activities()
                .into_iter()
                .filter(|(pid, a)| *pid == own || a.state != "starting" && (superuser || reaches(a)))
                .map(|(pid, a)| {
                    let me = pid == own;
                    let running = me || a.state == "active";
                    catalog::SessionInfo {
                        id: i64::from(pid) & 0x7fff,
                        login: a.user,
                        database: a.database,
                        program: if me { app.clone() } else { a.application_name },
                        host: me.then(|| host.clone()),
                        address: if me { peer.map(|p| p.ip().to_string()) } else { a.client_addr.map(|i| i.to_string()) },
                        port: if me { peer.map(|p| p.port()) } else { a.client_port },
                        running,
                        in_transaction: me && open || a.xact_start.is_some() && a.state != "active" || a.state.starts_with("idle in"),
                        command: if me {
                            "SELECT".to_string()
                        } else {
                            a.query.split_whitespace().next().unwrap_or_default().to_ascii_uppercase()
                        },
                        started: utc_text(a.backend_start),
                        request_started: a.query_start.map(utc_text),
                    }
                })
                .collect();
        }
        if wants.comments && database.has_table(crate::core::rql::comments::COMMENT_TABLE) {
            let read = format!("SELECT tbl, col, body FROM {}", crate::core::rql::comments::COMMENT_TABLE);
            if let Ok((_, rows)) = self.read_guarded(&read, true).await {
                x.comments = rows
                    .into_iter()
                    .filter_map(|r| {
                        let mut r = r.into_iter();
                        Some((r.next()??, r.next()?, r.next()??))
                    })
                    .filter(|(t, ..)| x.sees(t) && (database.has_table(t) || database.views.contains(t)))
                    .collect();
            }
        }
        if wants.rows
            && let Ok((_, rows)) = self.read_guarded("SELECT relname, reltuples FROM pg_catalog.pg_class WHERE relkind IN ('r', 'p')", false).await
        {
            x.rows = rows
                .into_iter()
                .filter_map(|r| {
                    let mut r = r.into_iter();
                    let name = r.next()??;
                    let count: f64 = r.next()??.parse().ok()?;
                    (count >= 0.0).then(|| (engine_key(&name).into_owned(), count as i64))
                })
                .collect();
        }
        if wants.sequences
            && let Ok((_, rows)) = self.read_guarded("SELECT sequencename, start_value, increment_by FROM pg_catalog.pg_sequences", false).await
        {
            x.sequences = rows
                .into_iter()
                .filter_map(|r| {
                    let mut r = r.into_iter();
                    Some((r.next()??.to_lowercase(), r.next()??.parse().ok()?, r.next()??.parse().ok()?))
                })
                .collect();
        }
        self.extras = x;
    }

    /// The views `x`'s login may see, with their columns (and, for `types`,
    /// what the engine describes them as) and T-SQL definitions.
    async fn read_views(&mut self, database: &Arc<Database>, x: &mut Extras, types: bool) {
        let read = format!("SELECT name, definition, columns FROM {} ORDER BY name", crate::core::rql::views::VIEW_TABLE);
        let Ok((_, rows)) = self.read_guarded(&read, true).await else { return };
        // Each as CREATE VIEW gave it, while the view is still that one.
        let mut written: HashMap<String, (Option<String>, Option<String>)> = HashMap::new();
        if database.has_table(translate::NAMES_TABLE) {
            let marks = format!(
                "SELECT rel, col, shown FROM {} WHERE col IN ('{}', '{}')",
                translate::NAMES_TABLE,
                translate::DEFINITION_MARK,
                translate::STORED_MARK
            );
            for row in self.read_names(&marks).await.unwrap_or_default() {
                let mut row = row.into_iter().map(Option::unwrap_or_default);
                let (Some(rel), Some(col), Some(text)) = (row.next(), row.next(), row.next()) else { continue };
                let entry = written.entry(engine_key(&rel).into_owned()).or_default();
                if col == translate::DEFINITION_MARK {
                    entry.0 = Some(text);
                } else {
                    entry.1 = Some(text);
                }
            }
        }
        // Stopped by the last statement's limit, a view kept text for the type
        // of each column. Put back after: that statement may be still to run.
        let levels = std::mem::replace(self.recursion_levels.get_mut(), u32::MAX);
        for row in rows {
            let mut row = row.into_iter().map(Option::unwrap_or_default);
            let (Some(name), Some(stored), Some(columns)) = (row.next(), row.next(), row.next()) else { continue };
            // A materialized view is kept, and listed, as a table.
            if database.has_table(&name) || !x.sees(&name) {
                continue;
            }
            let mut columns: Vec<(String, u32, i32)> =
                columns.lines().filter(|c| !c.is_empty()).map(|c| (c.to_string(), 25, -1)).collect();
            if types {
                let quoted = format!("\"{}\"", name.replace('"', "\"\""));
                if let Ok((fields, _)) = self.read_guarded(&format!("SELECT * FROM {quoted} LIMIT 0"), false).await
                    && !fields.is_empty()
                {
                    columns = fields.into_iter().map(|f| (f.name, f.type_oid, f.type_modifier)).collect();
                }
            }
            let definition = x.defines(&name).then(|| match written.remove(&name) {
                Some((Some(text), Some(engine))) if engine == stored => text,
                _ => format!("CREATE VIEW [dbo].[{}] AS {stored}", self.names.table_shown(&name).replace(']', "]]")),
            });
            x.views.push(catalog::ViewInfo { name, columns, definition });
        }
        *self.recursion_levels.get_mut() = levels;
    }

    /// One read, savepoint-guarded in a transaction: with `system` of the
    /// front end's own catalogue ([`Self::silent_as`]), else as the login.
    async fn read_guarded(&mut self, sql: &str, system: bool) -> Result<(Vec<PgField>, Vec<Vec<Option<String>>>), PgNotice> {
        let guard = self.bridge().in_block();
        if guard {
            self.silent(&format!("SAVEPOINT {ROUTINE_SAVEPOINT}")).await?;
        }
        let r = self.query_bound_as(sql, &[], system).await.map(|(fields, rows, _)| (fields, rows));
        if guard {
            if r.is_err() {
                let _ = self.silent(&format!("ROLLBACK TO SAVEPOINT {ROUTINE_SAVEPOINT}")).await;
            }
            let _ = self.silent(&format!("RELEASE SAVEPOINT {ROUTINE_SAVEPOINT}")).await;
        }
        r
    }

    /// A read of the recorded names, which waits at most [`NAMES_WAIT`] for
    /// another session's lock on their table. By the session's
    /// `lock_timeout`, and not by a cancel: that would stop the batch the
    /// read is for.
    async fn read_names(&mut self, sql: &str) -> Result<Vec<Vec<Option<String>>>, PgNotice> {
        let (_, shown, _) = self.query_bound_as("SHOW lock_timeout", &[], false).await?;
        let before = shown.into_iter().next().and_then(|r| r.into_iter().next().flatten()).unwrap_or_else(|| "0".to_string());
        self.silent(&format!("SET lock_timeout = {}", NAMES_WAIT.as_millis())).await?;
        let read = self.read_guarded(sql, true).await.map(|(_, rows)| rows);
        let back = format!("SET lock_timeout = '{}'", before.replace('\'', "''"));
        // Stopped by the batch's end, it is no part of the batch any more.
        if self.silent(&back).await.is_err() {
            let _ = self.bridge().over();
            let _ = self.silent(&back).await;
        }
        read
    }

    /// [`Self::extras`] again, when a statement of this batch may have
    /// changed them.
    async fn fresh_extras(&mut self) {
        if self.extras_stale && self.extras_wants.any {
            self.read_extras().await;
        }
    }

    async fn load_procedure(&mut self, name: &str) -> Result<Option<String>, TsqlError> {
        if !self.has_routine_table() {
            return Ok(None);
        }
        let (_, rows) = self
            .system_fetch_guarded(&format!(
                "SELECT definition FROM __rdb_routines WHERE name = {} AND dialect = 'tsql'",
                crate::sqlcompat::string_sql(name.as_bytes())
            ))
            .await
            .map_err(|e| self.engine_error(&e))?;
        Ok(rows
            .into_iter()
            .next()
            .and_then(|r| r.into_iter().next().flatten()))
    }

    /// CREATE / ALTER PROCEDURE, which is its batch.
    async fn procedure_ddl(
        &mut self,
        text: &str,
        tokens: &[Token],
    ) -> Option<Result<(), TsqlError>> {
        let def = routines::parse_create(tokens)?;
        Some(match def {
            Ok(d) => self.define_procedure(text, tokens, d).await,
            Err(e) => Err(e),
        })
    }

    async fn define_procedure(
        &mut self,
        text: &str,
        tokens: &[Token],
        def: ProcDef,
    ) -> Result<(), TsqlError> {
        // A body that does not parse is refused now, as SQL Server does.
        self.statements_of(&tokens[def.body_start..])?;
        // Kept as CREATE PROCEDURE …, however it was made.
        let proc_at = match def.mode {
            routines::Mode::Create => 1,
            routines::Mode::CreateOrAlter => 3,
            routines::Mode::Alter => 1,
        };
        let definition = format!("CREATE {}", text[tokens[proc_at].span.0..].trim_end());
        let taken = || {
            TsqlError::new(
                2714,
                format!(
                    "There is already an object named '{}' in the database.",
                    def.name
                ),
            )
        };
        if self.bridge().database.has_table(&def.name) {
            return Err(taken());
        }
        if !self.has_routine_table() {
            self.system_guarded(routines::CREATE_ROUTINE_TABLE)
                .await
                .map_err(|e| self.engine_error(&e))?;
        }
        let (_, rows) = self
            .system_fetch_guarded(&format!(
                "SELECT dialect FROM __rdb_routines WHERE name = {}",
                crate::sqlcompat::string_sql(def.name.as_bytes())
            ))
            .await
            .map_err(|e| self.engine_error(&e))?;
        let existing = rows
            .into_iter()
            .next()
            .and_then(|r| r.into_iter().next().flatten());
        match (def.mode, existing.as_deref()) {
            (_, Some(d)) if d != "tsql" => return Err(taken()),
            (routines::Mode::Create, Some(_)) => return Err(taken()),
            (routines::Mode::Alter, None) => {
                return Err(TsqlError::new(
                    208,
                    format!("Invalid object name '{}'.", def.name),
                ));
            }
            _ => {}
        }
        let lit = |v: &str| crate::sqlcompat::string_sql(v.as_bytes());
        let sql = if existing.is_some() {
            format!("UPDATE __rdb_routines SET definition = {} WHERE name = {}", lit(&definition), lit(&def.name))
        } else {
            format!(
                "INSERT INTO __rdb_routines (name, dialect, definition) VALUES ({}, 'tsql', {})",
                lit(&def.name),
                lit(&definition)
            )
        };
        self.system_fetch_guarded(&sql)
            .await
            .map_err(|e| self.engine_error(&e))?;
        self.routine_cache = None;
        Ok(())
    }

    async fn drop_procedure(&mut self, tokens: &[Token]) -> Result<Flow, TsqlError> {
        let if_exists = kw(tokens, 2, "IF") && kw(tokens, 3, "EXISTS");
        let mut k = if if_exists { 4 } else { 2 };
        let mut names = Vec::new();
        loop {
            let (name, j) = routines::object_name_at(tokens, k)
                .ok_or_else(|| TsqlError::syntax("DROP PROCEDURE needs a name"))?;
            names.push(name);
            k = j;
            if tokens.get(k).is_some_and(|t| t.is_op(",")) {
                k += 1;
                continue;
            }
            break;
        }
        for name in names {
            let removed = if self.has_routine_table() {
                let tag = self
                    .system_guarded(&format!(
                        "DELETE FROM __rdb_routines WHERE name = {} AND dialect = 'tsql'",
                        crate::sqlcompat::string_sql(name.as_bytes())
                    ))
                    .await
                    .map_err(|e| self.engine_error(&e))?;
                tag_count(&tag).unwrap_or(0)
            } else {
                0
            };
            if removed == 0 && !if_exists {
                return Err(TsqlError::new(
                    3701,
                    format!(
                        "Cannot drop the procedure '{name}', because it does not exist or you do not have permission."
                    ),
                ));
            }
        }
        self.routine_cache = None;
        self.statement_done(0, 0, 0);
        Ok(Flow::Next)
    }

    /// Runs a stored procedure: its parameters are its variables, in a
    /// scope of their own.
    async fn call_procedure(
        &mut self,
        name: &str,
        args: Vec<ProcArg>,
    ) -> Result<ProcOutcome, TsqlError> {
        let definition = self.load_procedure(name).await?.ok_or_else(|| {
            TsqlError::new(2812, format!("Could not find stored procedure '{name}'."))
        })?;
        let tokens = lex::lex(&definition).map_err(|e| TsqlError::syntax(e.0))?;
        let def = routines::parse_create(&tokens)
            .ok_or_else(|| TsqlError::syntax("a stored definition is not a procedure"))??;
        if self.nest_level >= routines::MAX_NESTING {
            return Err(TsqlError::new(
                217,
                "Maximum stored procedure, function, trigger, or view nesting level exceeded (limit 32).",
            ));
        }
        // Arguments to parameters: positional first, then by name.
        let mut values: Vec<Option<Value>> = vec![None; def.params.len()];
        let mut supplied = vec![false; def.params.len()];
        let mut wants: Vec<Option<usize>> = vec![None; def.params.len()];
        let mut position = 0usize;
        for (a, arg) in args.iter().enumerate() {
            let k = match &arg.name {
                Some(n) => def
                    .params
                    .iter()
                    .position(|p| p.name == *n)
                    .ok_or_else(|| {
                        TsqlError::new(
                            8145,
                            format!("@{n} is not a parameter for procedure {name}."),
                        )
                    })?,
                None => {
                    if position >= def.params.len() {
                        return Err(TsqlError::new(
                            8144,
                            format!(
                                "Procedure or function {name} has too many arguments specified."
                            ),
                        ));
                    }
                    position += 1;
                    position - 1
                }
            };
            if arg.output {
                if !def.params[k].output {
                    return Err(TsqlError::new(
                        8162,
                        format!(
                            "The formal parameter \"@{}\" was not declared as an OUTPUT parameter, but the actual parameter passed in requested output.",
                            def.params[k].name
                        ),
                    ));
                }
                wants[k] = Some(a);
            }
            if let Some(v) = &arg.value {
                values[k] = Some(v.clone());
                supplied[k] = true;
            }
        }
        for (k, p) in def.params.iter().enumerate() {
            if supplied[k] {
                continue;
            }
            match &p.default {
                Some(d) => values[k] = Some(self.evaluate(d, None).await?),
                None => {
                    return Err(TsqlError::new(
                        201,
                        format!(
                            "Procedure or function '{name}' expects parameter '@{}', which was not supplied.",
                            p.name
                        ),
                    ));
                }
            }
        }
        let saved_vars = std::mem::take(&mut self.vars);
        let saved_return = self.return_value.take();
        let mut bound = Ok(());
        for (k, p) in def.params.iter().enumerate() {
            let (string, numeric) = routines::type_flags(&p.ty);
            let ansi = p
                .ty
                .split(|c: char| c == '(' || c.is_whitespace())
                .next()
                .is_some_and(|w| matches!(w.to_ascii_uppercase().as_str(), "CHAR" | "VARCHAR" | "TEXT"));
            self.vars.insert(
                p.name.clone(),
                Var {
                    value: Value::Null,
                    string,
                    numeric,
                    ansi,
                    declared: p.declared.clone(),
                },
            );
            if let Err(e) = self.assign(&p.name, values[k].take().unwrap_or(Value::Null)) {
                bound = Err(e);
                break;
            }
        }
        let run = match bound {
            Ok(()) => {
                // What its body reads of the catalogue, which the EXEC's own
                // text does not say.
                self.refresh_routines_for(&definition).await;
                self.nest_level += 1;
                self.scopes.push(LocalScope {
                    owns_temps: true,
                    ..Default::default()
                });
                let r = match self.statements_of(&tokens[def.body_start..]) {
                    Ok(stmts) => {
                        let options = (self.rowcount_limit, self.noexec);
                        let r = self.run_list(&definition, &stmts, None).await;
                        (self.rowcount_limit, self.noexec) = options;
                        r
                    }
                    Err(e) => Ok(Err(e)),
                };
                self.end_scope().await;
                self.nest_level -= 1;
                r
            }
            Err(e) => Ok(Err(e)),
        };
        let outputs = def
            .params
            .iter()
            .enumerate()
            .filter_map(|(k, p)| {
                let a = wants[k]?;
                Some((
                    a,
                    self.vars
                        .get(&p.name)
                        .map(|v| v.value.clone())
                        .unwrap_or(Value::Null),
                ))
            })
            .collect();
        let status = self.return_value.take().unwrap_or(0);
        self.return_value = saved_return;
        self.vars = saved_vars;
        let flow = match run {
            Ok(Ok(flow)) => flow,
            Ok(Err(e)) => return Err(e),
            Err(e) => return Err(TsqlError::new(50000, e.to_string())),
        };
        Ok(ProcOutcome {
            status,
            outputs,
            flow,
        })
    }
}

/// MERGE (see [`super::merge`]).
impl Session {
    /// T-SQL run as a statement of the session's, its rows kept here:
    /// (columns, rows, rows affected).
    async fn exec_tsql(
        &mut self,
        tokens: Vec<Token>,
        params: Option<&ParamCtx>,
    ) -> Result<(Vec<PgField>, Vec<Vec<Option<String>>>, u64), TsqlError> {
        let tokens = self.bind_names(&tokens).unwrap_or(tokens);
        if let Some(p) = params {
            p.used.lock().clear();
        }
        let forward = self.translated(tokens, params, |t, env| translate::translate("", t, env))?;
        let bound = bound_values(params);
        let mut last = (Vec::new(), Vec::new(), 0);
        for sql in forward.statements {
            log::debug!("MERGE step: {sql}");
            let (f, r, tag) = self
                .query_bound(&sql, &bound)
                .await
                .map_err(|e| self.engine_error(&e))?;
            last = (f, r, tag_count(&tag).unwrap_or(0));
        }
        Ok(last)
    }

    async fn merge(
        &mut self,
        tokens: &[Token],
        params: Option<&ParamCtx>,
    ) -> Result<Flow, TsqlError> {
        let levels = translate::recursion_levels(tokens)?;
        // The CTEs in front of it that it reads, each a table filled first.
        let (copies, tokens) = if kw(tokens, 0, "WITH") {
            let mut seq = self.temp_seq;
            let read = self.translated(tokens.to_vec(), params, |t, env| {
                translate::with_write::merge_copies(t, env, || {
                    seq += 1;
                    format!("#rdb_merge{seq}")
                })
            });
            self.temp_seq = seq;
            read?
        } else {
            (Vec::new(), tokens.to_vec())
        };
        let m = super::merge::parse(&tokens)?;
        let database = self.bridge().database.clone();
        if !database.has_table(&m.target_name) {
            return Err(TsqlError::new(
                208,
                format!("Invalid object name '{}'.", m.target_name),
            ));
        }
        let pk = database
            .schema_view(&m.target_name)
            .and_then(|v| v.schema().primary_key.clone());
        let outer = self.bridge().in_block();
        self.silent(if outer {
            "SAVEPOINT rdb_tds_merge"
        } else {
            "BEGIN"
        })
        .await
        .map_err(|e| self.engine_error(&e))?;
        self.merge_levels = levels;
        let r = match self.copy_ctes(&copies, params).await {
            Ok(()) => self.merge_steps(&m, pk.as_deref(), params).await,
            Err(e) => Err(e),
        };
        self.merge_levels = None;
        if r.is_ok() {
            for (table, _) in &copies {
                let table = ident_sql(&self.temp_name(table));
                let _ = self.silent(&format!("DROP TABLE IF EXISTS {table}")).await;
            }
        }
        let end = match (&r, outer) {
            (Ok(_), true) => "RELEASE SAVEPOINT rdb_tds_merge",
            (Ok(_), false) => "COMMIT",
            (Err(_), true) => "ROLLBACK TO SAVEPOINT rdb_tds_merge",
            (Err(_), false) => "ROLLBACK",
        };
        let ended = self.silent(end).await;
        if outer && r.is_err() {
            let _ = self.silent("RELEASE SAVEPOINT rdb_tds_merge").await;
        }
        let n = r?;
        ended.map_err(|e| self.engine_error(&e))?;
        self.rowcount = n as i64;
        self.statement_done(if self.nocount { 0 } else { tds::DONE_COUNT }, 0xc1, n);
        Ok(Flow::Next)
    }

    /// Fills the tables a MERGE reads its CTEs from
    /// ([`translate::with_write::merge_copies`]).
    async fn copy_ctes(&mut self, copies: &[(String, Vec<Token>)], params: Option<&ParamCtx>) -> Result<(), TsqlError> {
        for (table, query) in copies {
            let query = self.bind_names(query).unwrap_or_else(|| query.clone());
            if let Some(p) = params {
                p.used.lock().clear();
            }
            let forward =
                self.translated(query, params, |t, env| translate::translate("", translate::typed_parameters(t, env, true)?, env))?;
            let bound = bound_values(params);
            let table = ident_sql(&self.temp_name(table));
            for sql in forward.statements {
                self.query_bound(&format!("CREATE TABLE {table} AS {sql}"), &bound)
                    .await
                    .map_err(|e| self.engine_error(&e))?;
            }
        }
        Ok(())
    }

    async fn merge_steps(
        &mut self,
        m: &super::merge::Merge,
        pk: Option<&str>,
        params: Option<&ParamCtx>,
    ) -> Result<u64, TsqlError> {
        use super::merge::t;
        let alias = Token::new(Tok::Quoted(m.source_alias.clone()));
        let mut copied = None;
        let mut source = Vec::new();
        if m.derived_source() {
            // The engine correlates with a table, not a derived one.
            self.temp_seq += 1;
            let tmp = format!("#rdb_merge{}", self.temp_seq);
            let mut copy = t("SELECT * INTO");
            copy.push(Token::new(Tok::Quoted(tmp.clone())));
            copy.extend(t("FROM"));
            copy.extend(m.source.iter().cloned());
            copy.extend(t("AS"));
            copy.push(alias.clone());
            if let Some(cols) = &m.source_columns {
                copy.push(Token::op("("));
                copy.extend(cols.iter().cloned());
                copy.push(Token::op(")"));
            }
            let copy = self.translated(copy, params, |t, env| translate::typed_parameters(t, env, true))?;
            self.exec_tsql(copy, params).await?;
            copied = Some(self.temp_name(&tmp));
            source.push(Token::new(Tok::Quoted(tmp)));
        } else {
            source.extend(m.source.iter().cloned());
        }
        source.extend(t("AS"));
        source.push(alias);
        let r = self.merge_run(m, &source, pk, params).await;
        if let Some(table) = copied {
            let _ = self
                .silent(&format!("DROP TABLE IF EXISTS {}", ident_sql(&table)))
                .await;
        }
        r
    }

    async fn merge_run(
        &mut self,
        m: &super::merge::Merge,
        source: &[Token],
        pk: Option<&str>,
        params: Option<&ParamCtx>,
    ) -> Result<u64, TsqlError> {
        let steps = super::merge::steps(m, source, pk)?;
        if let Some(d) = steps.duplicates {
            let (_, rows, _) = self.exec_tsql(d, params).await?;
            if !rows.is_empty() {
                return Err(TsqlError::new(
                    8672,
                    "The MERGE statement attempted to UPDATE or DELETE the same row more than once. This happens when a target row matches more than one source row. A MERGE statement cannot UPDATE/DELETE the same row of the target table multiple times. Refine the ON clause to ensure a target row matches at most one source row, or use the GROUP BY clause to group the source rows.",
                ));
            }
        }
        let inserting = match steps.to_insert {
            Some((select, columns, default)) => {
                let (fields, rows, _) = self.exec_tsql(select, params).await?;
                Some((fields, rows, columns, default))
            }
            None => None,
        };
        let mut total = 0u64;
        for w in steps.writes {
            total += self.exec_tsql(w, params).await?.2;
        }
        let Some((fields, rows, columns, default)) = inserting else {
            return Ok(total);
        };
        if rows.is_empty() {
            return Ok(total);
        }
        let table = ident_sql(&m.target_name);
        if default {
            for _ in &rows {
                let tag = self
                    .silent(&format!("INSERT INTO {table} DEFAULT VALUES"))
                    .await
                    .map_err(|e| self.engine_error(&e))?;
                total += tag_count(&tag).unwrap_or(0);
            }
            return Ok(total);
        }
        let columns = match columns {
            Some(c) => c,
            None => {
                // All the columns but an identity, in the table's order.
                let view = self
                    .bridge()
                    .database
                    .schema_view(&m.target_name)
                    .ok_or_else(|| {
                        TsqlError::new(208, format!("Invalid object name '{}'.", m.target_name))
                    })?;
                let schema = view.schema();
                schema
                    .fields
                    .iter()
                    .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
                    .filter(|f| {
                        !schema.defaults.iter().any(|d| {
                            !d.is_deleted
                                && d.column == f.name
                                && d.expression
                                    .trim_start()
                                    .to_ascii_lowercase()
                                    .starts_with("nextval(")
                        })
                    })
                    .map(|f| f.name.clone())
                    .collect()
            }
        };
        if columns.len() != fields.len() {
            return Err(TsqlError::new(
                110,
                "There are fewer columns in the INSERT statement than values specified in the VALUES clause.",
            ));
        }
        // The columns that keep a seventh digit, which is written beside them:
        // the engine rounds the value to the microsecond.
        let ticks = translate::tick_columns(&Scope { s: self, params }, &m.target_name);
        let ticks: Vec<usize> =
            (0..columns.len()).filter(|&k| ticks.iter().any(|(c, _)| c.eq_ignore_ascii_case(&columns[k]))).collect();
        let cols = columns
            .iter()
            .map(|c| ident_sql(c))
            .chain(ticks.iter().map(|&k| ident_sql(&translate::tick_column(&columns[k]))))
            .collect::<Vec<_>>()
            .join(", ");
        let per = (30_000 / columns.len().max(1)).max(1);
        for chunk in rows.chunks(per) {
            let mut values = Vec::with_capacity(chunk.len());
            let mut bound = Vec::with_capacity(chunk.len() * columns.len());
            for row in chunk {
                let mut slots = Vec::with_capacity(columns.len());
                for (k, cell) in row.iter().enumerate() {
                    bound.push((
                        0i16,
                        cell.as_ref().map(|c| c.as_bytes().to_vec()),
                        fields[k].type_oid,
                    ));
                    slots.push(format!("${}", bound.len()));
                }
                for &k in &ticks {
                    slots.push(format!("CAST(__rdb_t7_digit({}) AS smallint)", slots[k]));
                }
                values.push(format!("({})", slots.join(", ")));
            }
            let sql = format!("INSERT INTO {table} ({cols}) VALUES {}", values.join(", "));
            let (_, _, tag) = self
                .query_bound(&sql, &bound)
                .await
                .map_err(|e| self.engine_error(&e))?;
            total += tag_count(&tag).unwrap_or(0);
        }
        Ok(total)
    }
}

/// Bulk loads (SqlBulkCopy, bcp): INSERT BULK names the table, then a bulk
/// load message carries the rows.
impl Session {
    fn insert_bulk(&mut self, tokens: &[Token]) -> Result<Flow, TsqlError> {
        let (name, _) = routines::object_name_at(tokens, 2)
            .ok_or_else(|| TsqlError::syntax("INSERT BULK needs a table"))?;
        let name = if name.starts_with('#') {
            self.temp_name(&name)
        } else {
            name
        };
        if !self.bridge().database.has_table(&name) {
            return Err(TsqlError::new(
                208,
                format!("Invalid object name '{name}'."),
            ));
        }
        self.bulk_target = Some(name);
        self.statement_done(0, 0, 0);
        Ok(Flow::Next)
    }

    /// A bulk load is one statement: its time, an attention and the client
    /// leaving end it.
    async fn bulk_load(&mut self, message: &Message) -> Result<u64, TsqlError> {
        let whole = self.begin_whole();
        if whole {
            self.bridge().doing(b"INSERT BULK");
        }
        let loaded = self.bulk_rows(message).await;
        if whole {
            self.bridge().end_whole();
        }
        loaded
    }

    async fn bulk_rows(&mut self, message: &Message) -> Result<u64, TsqlError> {
        self.verb = "INSERT";
        let table = self.bulk_target.take().ok_or_else(|| {
            TsqlError::new(
                4022,
                "Bulk load data was expected but not sent. The batch will be terminated.",
            )
        })?;
        let invalid = |e: io::Error| {
            TsqlError::new(
                4815,
                format!("Received an invalid column length from the bcp client: {e}"),
            )
        };
        // The message stays until its last row is written.
        let mut held = crate::core::large_memory::Growth::default();
        held.reach(message.payload.len() as u64).map_err(|why| TsqlError::new(701, why))?;
        let (columns, mut left) = tds::read_bulk(&message.payload).map_err(invalid)?;
        let per = (30_000 / columns.len().max(1)).max(1);
        let mut rows = left.next(&columns, per).map_err(invalid)?;
        if rows.is_empty() {
            return Ok(0);
        }
        // One transaction, as SQL Server's batch is (BatchSize 0).
        let outer = self.bridge().in_block();
        self.silent(if outer {
            "SAVEPOINT rdb_tds_bulk"
        } else {
            "BEGIN"
        })
        .await
        .map_err(|e| self.engine_error(&e))?;
        let mut total = 0u64;
        let mut failed = None;
        while !rows.is_empty() {
            if let Err(e) = self.step().await {
                failed = Some(e);
                break;
            }
            let chunk = &rows[..];
            let mut values = Vec::with_capacity(chunk.len());
            let mut bound = Vec::with_capacity(chunk.len() * columns.len());
            for row in chunk {
                let mut slots = Vec::with_capacity(row.len());
                for (value, oid) in row {
                    bound.push(match value {
                        ParamValue::Null => (0i16, None, 0u32),
                        ParamValue::Text(t) => (0, Some(t.clone().into_bytes()), untyped_time(*oid)),
                        ParamValue::Bytes(b) => (1, Some(b.clone()), 17),
                    });
                    slots.push(format!("${}", bound.len()));
                }
                values.push(slots);
            }
            // A column keeping a 100 ns digit: its values split into the
            // column's and the digit's (`translate::with_ticks`).
            let names: Vec<String> = columns.iter().map(|c| ident_sql(&c.name.to_lowercase())).collect();
            let texts: Vec<Vec<translate::KnownText>> = chunk
                .iter()
                .map(|row| {
                    row.iter()
                        .map(|(v, _)| match v {
                            ParamValue::Null => Some(None),
                            ParamValue::Text(t) => Some(Some(t.clone())),
                            ParamValue::Bytes(_) => None,
                        })
                        .collect()
                })
                .collect();
            let (names, values) = translate::with_ticks(&Scope { s: self, params: None }, &table, &names, values, &texts);
            let values: Vec<String> = values.iter().map(|r| format!("({})", r.join(", "))).collect();
            let cols = names.join(", ");
            let sql = format!(
                "INSERT INTO {} ({cols}) VALUES {}",
                ident_sql(&table),
                values.join(", ")
            );
            match self.query_bound(&sql, &bound).await {
                Ok((_, _, tag)) => total += tag_count(&tag).unwrap_or(0),
                Err(e) => {
                    failed = Some(self.engine_error(&e));
                    break;
                }
            }
            rows = match left.next(&columns, per) {
                Ok(next) => next,
                Err(e) => {
                    failed = Some(invalid(e));
                    break;
                }
            };
        }
        // Kept or undone whole, also when the load was stopped.
        let _ = self.bridge().over();
        let end = match (&failed, outer) {
            (None, true) => "RELEASE SAVEPOINT rdb_tds_bulk",
            (None, false) => "COMMIT",
            (Some(_), true) => "ROLLBACK TO SAVEPOINT rdb_tds_bulk",
            (Some(_), false) => "ROLLBACK",
        };
        let ended = self.silent(end).await;
        if outer && failed.is_some() {
            let _ = self.silent("RELEASE SAVEPOINT rdb_tds_bulk").await;
        }
        if let Some(e) = failed {
            return Err(e);
        }
        ended.map_err(|e| self.engine_error(&e))?;
        // SqlBulkCopy with KeepIdentity (and bcp -E) write the identity
        // column: its counter moves past them, as SQL Server's does.
        let identity = translate::identity_column(&self.bridge().database, &table);
        if let Some(column) = identity.filter(|c| columns.iter().any(|b| b.name.eq_ignore_ascii_case(c))) {
            self.advance_identity(&table, &column).await;
        }
        Ok(total)
    }

    /// The declared spellings, read again when stale (`NameCache`).
    /// A failed statement's error, with a constraint violation worded and
    /// named as SQL Server's: error 547 for a foreign key (`The INSERT
    /// statement conflicted with the FOREIGN KEY constraint …`), 2627 for a
    /// primary or unique key, 2601 for a unique index, every name as it
    /// was declared. Applications match on the number; tools show the
    /// text, where the engine's own named `denevcloud․erp․kids`.
    fn engine_error(&self, n: &PgNotice) -> TsqlError {
        let verb = self.verb;
        let mut e = error_from_engine(n);
        let Some(bridge) = self.bridge.as_ref() else { return e };
        let database = &bridge.database;
        let db = if self.database_shown.is_empty() { bridge.database_name.clone() } else { self.database_shown.clone() };
        let names = &self.names;
        // A foreign key's parent is named in DETAIL ("Key (..)=(..) is not
        // present in table \"p\"."), as PostgreSQL sends it.
        let full = match &n.detail {
            Some(d) => format!("{} {d}", n.message),
            None => n.message.clone(),
        };
        let quoted = quoted_names(&full);
        let dbo = |t: &str| format!("dbo.{}", names.table_shown(t));
        let foreign_key = |table: &str, name: &str| {
            database.schema_view(table).and_then(|v| {
                v.schema().foreign_keys.iter().find(|f| !f.is_deleted && f.name == name).cloned()
            })
        };
        let message = match n.code.as_str() {
            // The retype of a column an index depends on (5074): the index
            // as it was declared (recorded under `<table>__<index>`).
            _ if n.message.contains("\" depends on column \"") && quoted.len() >= 2 => {
                let index = quoted[0];
                let suffix = format!("__{}", index.to_lowercase());
                let shown = names
                    .objects
                    .iter()
                    .find(|(k, _)| k.ends_with(&suffix))
                    .map(|(_, v)| v.clone())
                    .unwrap_or_else(|| index.to_string());
                Some(format!("The index '{shown}' is dependent on column '{}'.", quoted[1]))
            }
            "23503" if n.message.starts_with("insert or update on table") && quoted.len() >= 3 => {
                let (child, fk, parent) = (quoted[0], quoted[1], quoted[quoted.len() - 1]);
                // A key over a case-insensitive column is kept on its
                // companion (`__ci_x`): the column it stands for, named.
                let column = foreign_key(child, fk)
                    .and_then(|f| f.parent_columns.first().cloned())
                    .map(|c| names.column_of(parent, &crate::core::rql::collation::base_of_key(&c)));
                Some(format!(
                    "The {verb} statement conflicted with the FOREIGN KEY constraint \"{}\". The conflict occurred in database \"{db}\", table \"{}\"{}.",
                    names.object_shown(fk),
                    dbo(parent),
                    column.map(|c| format!(", column '{c}'")).unwrap_or_default()
                ))
            }
            "23503" | "23001" if n.message.starts_with("update or delete on table") && quoted.len() >= 3 => {
                let (fk, child) = (quoted[1], quoted[2]);
                let column = foreign_key(child, fk)
                    .and_then(|f| f.columns.first().cloned())
                    .map(|c| names.column_of(child, &crate::core::rql::collation::base_of_key(&c)));
                Some(format!(
                    "The {verb} statement conflicted with the REFERENCE constraint \"{}\". The conflict occurred in database \"{db}\", table \"{}\"{}.",
                    names.object_shown(fk),
                    dbo(child),
                    column.map(|c| format!(", column '{c}'")).unwrap_or_default()
                ))
            }
            "23505" if n.message.starts_with("duplicate key value violates unique constraint") && !quoted.is_empty() => {
                let key = quoted[0];
                // The table holding the key, and whether it is the primary
                // key, a constraint or an index.
                let owner = database.table_names().into_iter().find_map(|t| {
                    let view = database.schema_view(&t)?;
                    let schema = view.schema();
                    if crate::core::rql::unique_key::primary_key_of_named(schema, &t).is_some_and(|k| k.name == key) {
                        return Some((t, Some(true)));
                    }
                    let k = schema.unique_keys.iter().find(|k| !k.is_deleted && k.name == key)?;
                    Some((t, if k.from_index { None } else { Some(false) }))
                });
                owner.map(|(table, kind)| {
                    let values = n.detail.as_deref().and_then(duplicate_values)
                        .map(|v| format!(" The duplicate key value is ({v})."))
                        .unwrap_or_default();
                    match kind {
                        None => {
                            e.number = self.shared.config.unique_index_error;
                            format!(
                                "Cannot insert duplicate key row in object '{}' with unique index '{}'.{values}",
                                dbo(&table),
                                names.object_shown(key)
                            )
                        }
                        Some(primary) => {
                            // A one-column primary key's declared name is
                            // recorded under `pk_<table>`, as sys.indexes reads it.
                            let shown = match names.objects.get(key) {
                                Some(s) => s.clone(),
                                None if primary => names
                                    .objects
                                    .get(&crate::sqlcompat::fit_name(format!("pk_{table}")))
                                    .cloned()
                                    .unwrap_or_else(|| names.object_shown(key)),
                                None => names.object_shown(key),
                            };
                            format!(
                                "Violation of {} constraint '{}'. Cannot insert duplicate key in object '{}'.{values}",
                                if primary { "PRIMARY KEY" } else { "UNIQUE KEY" },
                                shown,
                                dbo(&table)
                            )
                        }
                    }
                })
            }
            "23514" if n.message.starts_with("new row for relation") && quoted.len() >= 2 => {
                let (table, check) = (quoted[0], quoted[1]);
                // SQL Server names the column of a check over one column.
                let column = database.schema_view(table).and_then(|v| {
                    let schema = v.schema();
                    let c = schema.checks.iter().find(|c| !c.is_deleted && c.name == check)?;
                    let mut used: Vec<&str> = Vec::new();
                    for word in c.shown().split(|ch: char| !(ch.is_alphanumeric() || ch == '_')) {
                        let column = schema.fields.iter().find(|f| !f.name.starts_with("__") && f.name.eq_ignore_ascii_case(word));
                        if let Some(f) = column
                            && !used.contains(&f.name.as_str())
                        {
                            used.push(f.name.as_str());
                        }
                    }
                    (used.len() == 1).then(|| names.column_of(table, used[0]))
                });
                Some(format!(
                    "The {verb} statement conflicted with the CHECK constraint \"{}\". The conflict occurred in database \"{db}\", table \"{}\"{}.",
                    names.object_shown(check),
                    dbo(table),
                    column.map(|c| format!(", column '{c}'")).unwrap_or_default()
                ))
            }
            // (Of another name it is a constraint's or a sequence's, which the
            // engine's message tells.)
            "42P07" => self
                .creating
                .as_deref()
                .filter(|t| quoted.first().is_none_or(|q| q.eq_ignore_ascii_case(t)))
                .map(|t| format!("There is already an object named '{}' in the database.", names.table_shown(t))),
            "23502" if e.number == 515 && n.message.starts_with("null value in column") && quoted.len() >= 2 => {
                let (column, table) = (quoted[0], quoted[1]);
                Some(format!(
                    "Cannot insert the value NULL into column '{}', table '{db}.{}'; column does not allow nulls. {} fails.",
                    names.column_of(table, column),
                    dbo(table),
                    if verb == "UPDATE" { "UPDATE" } else { "INSERT" }
                ))
            }
            _ => None,
        };
        if let Some(m) = message {
            e.message = format!("{m} (SQLSTATE {})", n.code);
        }
        e
    }

    /// Whether `sql` is the statement making the recorded names' table and
    /// the table is there: made once, never under a client's transaction
    /// again.
    fn names_table_is_made(&self, sql: &str) -> bool {
        sql.starts_with(translate::CREATE_NAMES_TABLE)
            && self.bridge.as_ref().is_some_and(|b| b.database.has_table(translate::NAMES_TABLE))
    }

    /// Makes the recorded names' table before a DDL in the client's
    /// transaction records names, over a session of its own: made inside
    /// the transaction, it was locked until that ended, and every new
    /// connection to the database waited for it (`ensure_names`).
    async fn make_names_table(&mut self) {
        let Some(bridge) = self.bridge.as_ref() else { return };
        if bridge.database.has_table(translate::NAMES_TABLE) {
            return;
        }
        let database = bridge.database_name.clone();
        let Ok(side) = PgBridge::open(self.shared.catalog.clone(), &database, self.bridge_options(&database)).await else {
            return;
        };
        let main = self.bridge.replace(side);
        // Another session may be making it.
        let _ = self.silent("SET statement_timeout = 2000").await;
        if let Err(e) = self.query_bound_as(translate::CREATE_NAMES_TABLE_IN_FULL, &[], true).await {
            log::warn!("SQL Server session: making the recorded names' table failed: {}", e.message);
        }
        if let Some(side) = std::mem::replace(&mut self.bridge, main) {
            side.terminate().await;
        }
        // A client that asked to stop meanwhile stopped the side session.
        if self.wire.stop_asked() {
            let bridge = self.bridge();
            crate::pgwire::proxied::cancel(bridge.pid, bridge.key);
        }
    }

    /// What a batch answers when SET PARSEONLY or SET SHOWPLAN_* keeps it
    /// from running, or when it sets one of them; `None` to run `tokens`
    /// (what follows a SET PARSEONLY OFF, when the batch has one).
    ///
    /// The error matters as much as the plan: a tool sends `SET SHOWPLAN_XML
    /// ON`, then the user's statement, and goes on after an error. Refused,
    /// "Estimated plan" ran the statement it was to explain.
    fn held_back(&mut self, text: &str, tokens: &mut Vec<Token>) -> Option<Result<Flow, TsqlError>> {
        match plan::parse_only(tokens, self.parseonly) {
            Some(plan::ParseOnly { on, run_from }) => {
                self.parseonly = on;
                match run_from {
                    Some(k) => {
                        tokens.drain(..k);
                    }
                    // Its syntax alone. An ON makes the whole batch wait.
                    None => return Some(self.statements_of(tokens).map(|_| Flow::Next)),
                }
            }
            None if self.parseonly => return Some(self.statements_of(tokens).map(|_| Flow::Next)),
            None => {}
        }
        match plan::showplan(tokens) {
            Some(Ok(mode)) => {
                self.plan = mode;
                self.statement_done(0, 0, 0);
                return Some(Ok(Flow::Next));
            }
            Some(Err(e)) => return Some(Err(e)),
            None => {}
        }
        if self.plan != plan::PlanMode::Off {
            let stmts = match self.statements_of(tokens) {
                Ok(s) => s,
                Err(e) => return Some(Err(e)),
            };
            let (fields, rows) = plan::answer(self.plan, text, &stmts);
            self.send_rows(&fields, rows);
            return Some(Ok(Flow::Next));
        }
        // CREATE PROCEDURE is its batch: read here, as its parts are not
        // statements to skip one by one.
        if self.noexec && let Some(def) = routines::parse_create(tokens) {
            return Some(def.map(|_| Flow::Next));
        }
        None
    }

    async fn ensure_names(&mut self) {
        let Some(bridge) = self.bridge.as_ref() else { return };
        let database = Arc::as_ptr(&bridge.database) as usize;
        let has = bridge.database.has_table(translate::NAMES_TABLE);
        let fresh = self.names.database == database
            && !self.names.dirty
            && self.names.read.is_some_and(|r| r.elapsed() < NAMES_TTL);
        if fresh {
            return;
        }
        let mut cache = NameCache { database, read: Some(std::time::Instant::now()), ..Default::default() };
        if has {
            // Another session's open transaction may hold the table: the
            // connection opens all the same (`NAMES_WAIT`), with the names
            // read before, or none, and reads again soon.
            // (Not the views' texts, which `read_views` reads.)
            let read = format!(
                "SELECT rel, col, shown FROM {} WHERE col NOT IN ('{}', '{}')",
                translate::NAMES_TABLE,
                translate::DEFINITION_MARK,
                translate::STORED_MARK
            );
            let rows = self.read_names(&read).await;
            if rows.is_err() {
                if self.names.database == database {
                    cache = std::mem::take(&mut self.names);
                    cache.dirty = false;
                }
                cache.read = std::time::Instant::now().checked_sub(NAMES_TTL - std::time::Duration::from_secs(1));
            }
            if let Ok(rows) = rows {
                for row in rows {
                    let [Some(rel), Some(col), Some(shown)] = [row.first().cloned().flatten(), row.get(1).cloned().flatten(), row.get(2).cloned().flatten()]
                    else {
                        continue;
                    };
                    if let Some(object) = col.strip_prefix(translate::OBJECT_MARK) {
                        cache.objects.insert(engine_key(object).into_owned(), shown);
                        continue;
                    }
                    let (rel, col) = (engine_key(&rel).into_owned(), engine_key(&col).into_owned());
                    if !col.is_empty() {
                        cache
                            .columns
                            .entry(col.clone())
                            .and_modify(|e| {
                                if e.as_deref() != Some(shown.as_str()) {
                                    *e = None;
                                }
                            })
                            .or_insert_with(|| Some(shown.clone()));
                    }
                    cache.relations.entry(rel).or_default().insert(col, shown);
                }
                cache.tables = cache
                    .relations
                    .keys()
                    .map(|r| (crate::core::rql::catalog_model::oid_of(r) as u32, r.clone()))
                    .collect();
            }
        }
        self.names = cache;
        let current = self.bridge.as_ref().map(|b| b.database_name.clone()).unwrap_or_default();
        self.database_shown = self.database_names().await.get(&current).cloned().unwrap_or_default();
    }

    /// Moves `table`'s identity counter past the largest value its
    /// `column` holds, never back: SQL Server's identity after rows were
    /// written with their own values. Left as it was the next generated id
    /// was 1, and a copied table failed its inserts on duplicate keys as
    /// soon as the counter reached the first copied row.
    async fn advance_identity(&mut self, table: &str, column: &str) {
        let lit = |s: &str| format!("'{}'", s.replace('\'', "''"));
        let Ok((_, rows)) = self
            .fetch(&format!("SELECT pg_get_serial_sequence({}, {})", lit(table), lit(column)), &[])
            .await
        else {
            return;
        };
        let Some(Some(sequence)) = rows.first().and_then(|r| r.first()).cloned() else { return };
        let Ok((_, rows)) = self
            .fetch(&format!("SELECT max({}) FROM {}", ident_sql(column), ident_sql(table)), &[])
            .await
        else {
            return;
        };
        let Some(max) = rows.first().and_then(|r| r.first()).cloned().flatten().and_then(|m| m.parse::<i128>().ok()) else {
            return;
        };
        let Ok((_, rows)) = self.fetch(&format!("SELECT nextval({})", lit(&sequence)), &[]).await else { return };
        let Some(next) = rows.first().and_then(|r| r.first()).cloned().flatten().and_then(|m| m.parse::<i128>().ok()) else {
            return;
        };
        // `nextval` took one value; set the counter to the larger of it and
        // the column's maximum, so the next call answers past both.
        let value = max.max(next);
        if let Err(e) = self.silent(&format!("SELECT setval({}, {value})", lit(&sequence))).await {
            log::warn!("SQL Server session: could not move the identity of {table}.{column} past {max}: {}", e.message);
        }
    }

    /// sp_tablecollations_100: a row per column, the collation of its text
    /// (none: the engine compares bytes).
    async fn table_collations(&mut self, table: &str) -> Result<Flow, TsqlError> {
        self.ensure_names().await;
        let view = self
            .bridge()
            .database
            .schema_view(table)
            .ok_or_else(|| TsqlError::new(208, format!("Invalid object name '{table}'.")))?;
        let schema = view.schema();
        // Each column as declared, and for text its collation: the 5-byte
        // TDS collation SqlBulkCopy encodes a varchar/char/text value with,
        // and its name. Case-insensitive: SQL_Latin1_General_CP1_CI_AS
        // (LCID 1033, sort id 52); else by the bytes, Latin1_General_BIN2.
        let names: Vec<(String, Option<(String, String)>)> = schema
            .fields
            .iter()
            .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
            .map(|f| {
                let shown = self.names.shown(table, &f.name).unwrap_or_else(|| f.name.clone());
                let text = matches!(f.db_type, crate::core::db_type::DbType::STRING | crate::core::db_type::DbType::BPCHAR(_))
                    && !f.json_text;
                let collation = text.then(|| {
                    if crate::core::rql::collation::of(&f.name, &schema.fields).is_binary() {
                        ("\\x0904000200".to_string(), "Latin1_General_BIN2".to_string())
                    } else {
                        ("\\x0904d00034".to_string(), "SQL_Latin1_General_CP1_CI_AS".to_string())
                    }
                });
                (shown, collation)
            })
            .collect();
        let field = |name: &str, oid: u32| PgField {
            name: name.to_string(),
            table_oid: 0,
            column: 0,
            type_oid: oid,
            type_size: -1,
            type_modifier: -1,
        };
        let fields = vec![
            field("colid", 23),
            field("name", 25),
            field("tds_collation_100", 17),
            field("collation_100", 25),
        ];
        let rows = names
            .into_iter()
            .enumerate()
            .map(|(k, (n, collation))| {
                let (bytes, name) = match collation {
                    Some((b, c)) => (Some(b), Some(c)),
                    None => (None, None),
                };
                vec![Some((k + 1).to_string()), Some(n), bytes, name]
            })
            .collect();
        self.send_rows(&fields, rows);
        Ok(Flow::Next)
    }
}

/// The declared types of a table's columns, which the engine's result
/// descriptions do not carry (a `decimal(18,2)` is described as `numeric`).
impl Session {
    /// `SELECT * | col, … FROM table` under SET FMTONLY ON (SqlBulkCopy's
    /// probe): the columns as declared.
    fn declared_columns(&self, tokens: &[Token]) -> Option<Vec<Column>> {
        let from = find_top(tokens, 1, &["FROM"])?;
        let (table, end) = routines::object_name_at(tokens, from + 1)?;
        if end != tokens.len() && !tokens[end..].iter().all(|t| t.is_op(";")) {
            return None;
        }
        let table = if table.starts_with('#') {
            self.temp_name(&table)
        } else {
            table
        };
        let view = self.bridge.as_ref()?.database.schema_view(&table)?;
        let identity = translate::identity_column(&self.bridge.as_ref()?.database, &table);
        let schema = view.schema();
        let fields: Vec<_> = schema
            .fields
            .iter()
            .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
            .collect();
        let items = split_commas(&tokens[1..from]);
        let chosen: Vec<_> = if items.len() == 1 && items[0].len() == 1 && items[0][0].is_op("*") {
            fields
        } else {
            let mut chosen = Vec::new();
            for item in &items {
                let [t] = item.as_slice() else { return None };
                let name = t.ident()?;
                chosen.push(*fields.iter().find(|f| f.name.eq_ignore_ascii_case(name))?);
            }
            chosen
        };
        Some(
            chosen
                .into_iter()
                .map(|f| {
                    use crate::core::db_type::DbType as D;
                    use crate::core::rql::type_modifier::{TextTypmod, precision_of};
                    let oid = f.db_type.pg_oid();
                    let ty = match (&f.db_type, f.text_typmod()) {
                        (D::DECIMAL, _) => {
                            let scale = f
                                .scale
                                .unwrap_or(crate::core::value_codec::DECIMAL_SCALE)
                                .min(38);
                            let precision = precision_of(&f.name, &schema.type_modifiers)
                                .unwrap_or(38)
                                .clamp(scale.max(1), 38);
                            ColType::Decimal {
                                precision: precision as u8,
                                scale: scale as u8,
                            }
                        }
                        (D::STRING, Some(TextTypmod::Varchar(n) | TextTypmod::Bpchar(n)))
                            if n > 0 && n <= 4000 =>
                        {
                            ColType::NVarChar(Some(n as u16))
                        }
                        _ => match tds::column_type(oid, f.db_type.pg_typmod()).unwrap_or(ColType::NVarChar(None)) {
                            ColType::DateTimeOffset if f.without_time_zone => ColType::DateTime2,
                            other => other,
                        },
                    };
                    let oid = if oid == 1184 && f.without_time_zone {
                        1114
                    } else {
                        oid
                    };
                    Column {
                        name: self.names.shown(&table, &f.name).unwrap_or_else(|| f.name.clone()),
                        ty,
                        oid,
                        identity: identity.as_deref().is_some_and(|c| c.eq_ignore_ascii_case(&f.name)),
                    }
                })
                .collect(),
        )
    }
}

/// `sql`, a query, answering its columns and no row.
fn no_rows(sql: &str) -> String {
    let lower = sql.to_ascii_lowercase();
    if lower.contains(" limit ") || lower.contains(" union ") || lower.contains(" for update") {
        format!("SELECT * FROM ({sql}) AS __fmtonly LIMIT 0")
    } else {
        format!("{sql} LIMIT 0")
    }
}

/// The first statement of a batch that answers rows, in what runs in any
/// case or either way (SQL Server takes the first it meets).
fn first_query(stmts: &[Stmt]) -> Option<&[Token]> {
    stmts.iter().find_map(|s| match s {
        Stmt::Simple(t) => {
            let assigns = matches!(t.get(1).map(|t| &t.tok), Some(Tok::UserVar(_))) && t.get(2).is_some_and(|t| t.is_op("="));
            let query = (kw(t, 0, "SELECT") && !assigns && find_top(t, 0, &["INTO"]).is_none())
                || (kw(t, 0, "WITH") && translate::with_write::verb(t).is_none());
            query.then_some(&t[..])
        }
        Stmt::Block(b) => first_query(b),
        Stmt::If { then, otherwise, .. } => first_query(std::slice::from_ref(then.as_ref()))
            .or_else(|| otherwise.as_ref().and_then(|o| first_query(std::slice::from_ref(o.as_ref())))),
        Stmt::While { body, .. } => first_query(std::slice::from_ref(body.as_ref())),
        Stmt::Try { body, catch } => first_query(body).or_else(|| first_query(catch)),
    })
}

/// The values of a call's parameters, in the order of the declarations
/// (by name, or by position when unnamed).
fn bind_values(decls: &[Decl], params: &[tds::Param]) -> Vec<ParamValue> {
    let mut out = vec![ParamValue::Null; decls.len()];
    let mut position = 0;
    for p in params {
        let name = p.name.trim_start_matches('@').to_lowercase();
        let k = if name.is_empty() {
            position += 1;
            Some(position - 1)
        } else {
            decls.iter().position(|d| d.0 == name)
        };
        if let Some(k) = k {
            if k < out.len() {
                out[k] = p.value.clone();
            }
        }
    }
    out
}

/// The bind list for a statement translated with `params`.
fn bound_values(params: Option<&ParamCtx>) -> Vec<(i16, Option<Vec<u8>>, u32)> {
    let Some(p) = params else { return Vec::new() };
    p.used
        .lock()
        .iter()
        .map(
            |&k| match p.values.get(k).cloned().unwrap_or(ParamValue::Null) {
                ParamValue::Null => (0, None, 0),
                ParamValue::Text(t) => (0, Some(t.into_bytes()), 0),
                ParamValue::Bytes(b) => (1, Some(b), 17),
            },
        )
        .collect()
}

fn render_value(tokens: &[Token]) -> Option<String> {
    match tokens {
        [t] => match &t.tok {
            Tok::Num(n) => Some(n.clone()),
            Tok::Str(s) => Some(String::from_utf8_lossy(s).into_owned()),
            Tok::Word(w) => Some(w.clone()),
            _ => None,
        },
        [m, t] if m.is_op("-") => match &t.tok {
            Tok::Num(n) => Some(format!("-{n}")),
            _ => None,
        },
        _ => None,
    }
}

#[allow(dead_code)]
fn unused(_: &Arc<Database>, _: Ordering, _: Option<usize>) -> Option<usize> {
    find_top(&[], 0, &[])
}

/// Whether `sql` (engine SQL) only reads: re-running it changes nothing.
fn is_plain_select(sql: &str) -> bool {
    let upper = sql.trim_start().to_ascii_uppercase();
    if !(upper.starts_with("SELECT") || upper.starts_with('(') || upper.starts_with("WITH")) {
        return false;
    }
    // At any depth, outside quotes: a data-modifying CTE or subquery is a
    // write (`find_keyword` reads the top level only).
    let bytes = upper.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if crate::core::sql_scan::is_identifier_byte(bytes[i]) {
            let start = i;
            while i < bytes.len() && crate::core::sql_scan::is_identifier_byte(bytes[i]) {
                i += 1;
            }
            let word = &upper[start..i];
            if matches!(word, "INSERT" | "UPDATE" | "DELETE" | "MERGE" | "INTO" | "SHARE" | "TRUNCATE" | "COPY") {
                return false;
            }
            continue;
        }
        i += 1;
    }
    true
}

/// `sql` with each `$n` (outside quotes) replaced by its bound value as a
/// typed literal; `None` when a value cannot be written so.
fn inline_params(sql: &str, params: &[(i16, Option<Vec<u8>>, u32)], numbers: &[bool]) -> Option<String> {
    let literal = |n: usize| -> Option<String> {
        let (format, value, oid) = params.get(n)?;
        let declared_number = numbers.get(n).copied().unwrap_or(false);
        let Some(v) = value else { return Some("NULL".into()) };
        if *format == 1 {
            let hex: String = v.iter().map(|b| format!("{b:02x}")).collect();
            return Some(format!("'\\x{hex}'::bytea"));
        }
        let raw = std::str::from_utf8(v).ok()?;
        // A NUL has no place in statement text: not written in.
        if raw.contains('\0') {
            return None;
        }
        // Numbers bare, as LIMIT and OFFSET take only a number.
        let oid = *oid;
        // A parameter declared a number (no engine type is sent for one,
        // which infers it): bare.
        let number = matches!(oid, 20 | 21 | 23 | 700 | 701 | 1700) || (oid == 0 && declared_number);
        if number && is_plain_number(raw) {
            return Some(raw.to_string());
        }
        if oid == 16 && matches!(raw, "t" | "f" | "true" | "false") {
            return Some(if raw.starts_with('t') { "TRUE".into() } else { "FALSE".into() });
        }
        let text = raw.replace('\'', "''");
        let ty = match oid {
            16 => "boolean",
            20 => "bigint",
            21 => "smallint",
            23 => "integer",
            25 | 1043 => "text",
            700 => "real",
            701 => "double precision",
            1700 => "numeric",
            1082 => "date",
            1083 => "time",
            1114 => "timestamp",
            1184 => "timestamptz",
            2950 => "uuid",
            17 => "bytea",
            _ => return Some(format!("'{text}'")),
        };
        Some(format!("CAST('{text}' AS {ty})"))
    };
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len() + 32);
    let mut i = 0;
    let mut copied = 0;
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if bytes[i] == b'$' && bytes.get(i + 1).is_some_and(u8::is_ascii_digit)
            && (i == 0 || !crate::core::sql_scan::is_identifier_byte(bytes[i - 1]))
        {
            let mut j = i + 1;
            while j < bytes.len() && bytes[j].is_ascii_digit() {
                j += 1;
            }
            let n: usize = sql[i + 1..j].parse().ok()?;
            let value = literal(n.checked_sub(1)?)?;
            out.push_str(&sql[copied..i]);
            out.push_str(&value);
            copied = j;
            i = j;
            continue;
        }
        i += 1;
    }
    out.push_str(&sql[copied..]);
    Some(out)
}

/// A number as SQL writes one: `-12`, `3.50`, `1e-3`, nothing else.
fn is_plain_number(text: &str) -> bool {
    let body = text.strip_prefix(['-', '+']).unwrap_or(text);
    let (mantissa, exponent) = match body.find(['e', 'E']) {
        Some(at) => (&body[..at], Some(&body[at + 1..])),
        None => (body, None),
    };
    let (int, frac) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
    (!int.is_empty() || !frac.is_empty())
        && digits(int)
        && digits(frac)
        && exponent.is_none_or(|e| {
            let e = e.strip_prefix(['-', '+']).unwrap_or(e);
            !e.is_empty() && digits(e)
        })
}

/// Whether `sql` calls a function whose answer differs between runs.
fn calls_volatile(sql: &str) -> bool {
    let lower = sql.to_ascii_lowercase();
    ["nextval", "setval", "random", "gen_random_uuid", "uuidv4", "uuidv7", "uuid_generate", "clock_timestamp", "txid_current", "pg_logical_slot_get"]
        .iter()
        .any(|f| lower.contains(f))
}

#[cfg(test)]
mod inline_tests {
    use super::*;

    fn text(v: &str) -> (i16, Option<Vec<u8>>, u32) {
        (0, Some(v.as_bytes().to_vec()), 0)
    }

    #[test]
    fn a_duplicates_values_are_read_from_its_detail() {
        assert_eq!(duplicate_values("Key (id)=(1) already exists.").as_deref(), Some("1"));
        assert_eq!(duplicate_values("Key (a, f)=(it's, 1) already exists.").as_deref(), Some("it's, 1"));
        assert_eq!(duplicate_values("Key (a)=(x, y) already exists.").as_deref(), Some("x, y"));
        assert_eq!(duplicate_values("Key (a)=(1) is not present in table \"p\"."), None);
    }

    /// SQL Server's 530 names its MAXRECURSION, the engine the levels.
    #[test]
    fn a_recursion_past_its_limit_is_530() {
        let of = |message: &str| error_from_engine(&PgNotice { code: "54000".into(), message: message.into(), ..Default::default() });
        let e = of("the WITH clause 'a' failed: recursion stopped by rdb.recursion_levels after 101 levels: the WITH clause 'c' has rows past them");
        assert_eq!((e.number, e.class), (530, 16));
        assert!(e.message.starts_with("The statement terminated. The maximum recursion 100 has been exhausted before statement completion."), "{}", e.message);
        assert_eq!(of("another limit").number, 50000);
        assert_eq!(crate::pgwire::proxied::recursion_default(Some("tds")), Some(DEFAULT_LEVELS));
    }

    /// A value is written as a quoted literal whose text is exactly the
    /// value: a quote doubled, a backslash as itself (standard strings),
    /// so no value can end the literal and add SQL of its own.
    #[test]
    fn values_are_written_as_literals_that_cannot_escape() {
        let sql = "SELECT a FROM t WHERE b = $1 AND c = $2 AND d = $3 AND e = $4 LIMIT $5";
        let params = [
            text("x'); DROP TABLE t; --"),
            text("Е'\\"),
            (0, None, 0),
            (1, Some(vec![0x00, 0xff, b'\'']), 17),
            text("10"),
        ];
        let got = inline_params(sql, &params, &[false, false, false, false, true]).unwrap();
        assert_eq!(
            got,
            "SELECT a FROM t WHERE b = 'x''); DROP TABLE t; --' AND c = 'Е''\\' AND d = NULL AND e = '\\x00ff27'::bytea LIMIT 10"
        );
        // A number is bare only when it is one and declared one.
        assert_eq!(inline_params("SELECT $1", &[text("10")], &[false]).unwrap(), "SELECT '10'");
        assert_eq!(inline_params("SELECT $1", &[text("1; DROP TABLE t")], &[true]).unwrap(), "SELECT '1; DROP TABLE t'");
        assert_eq!(inline_params("SELECT $1", &[text("-1.5e3")], &[true]).unwrap(), "SELECT -1.5e3");
        // A `$1` inside a string or a quoted name is text, not a parameter.
        assert_eq!(
            inline_params("SELECT '$1', \"$1\", $1", &[text("v")], &[false]).unwrap(),
            "SELECT '$1', \"$1\", 'v'"
        );
        // A NUL is not written in; a missing parameter is no statement.
        assert!(inline_params("SELECT $1", &[text("a\0b")], &[false]).is_none());
        assert!(inline_params("SELECT $2", &[text("a")], &[false]).is_none());
    }

    /// A whole number is sent as the type its parameter is declared, and one
    /// that type does not hold as a bigint, never cut.
    #[test]
    fn a_whole_number_has_its_declared_type() {
        let decls = parse_declarations("@t tinyint, @s smallint, @i int, @g INTEGER = 1, @b bigint, @d decimal(9, 2), @n nvarchar(9)").unwrap();
        let oid = |name: &str, value: Option<&str>, nulls: bool| {
            let d = decls.iter().find(|d| d.0 == name).unwrap();
            number_oid(value, whole_type(&d.5).as_ref(), nulls)
        };
        for (name, value, want) in [
            ("t", "255", 21),
            ("t", "256", 20),
            ("t", "-1", 20),
            ("s", "-32768", 21),
            ("s", "32768", 20),
            ("i", "2147483647", 23),
            ("i", "2147483648", 20),
            ("i", "1.5", 1700),
            ("i", "x", 0),
            ("g", "7", 23),
            ("b", "7", 20),
            ("b", "9223372036854775808", 1700),
            ("d", "7", 20),
            ("d", "7.00", 1700),
        ] {
            assert_eq!(oid(name, Some(value), false), want, "{name} {value}");
        }
        assert_eq!((oid("i", None, true), oid("i", None, false), oid("d", None, true)), (23, 0, 0));
        assert!(whole_type(&decls[6].5).is_none());
        assert!(decls[..6].iter().all(|d| d.3) && !decls[6].3);
        assert_eq!(decls.iter().map(|d| wider_than_int(&d.5)).collect::<Vec<_>>(), [false, false, false, false, true, true, false]);
        // Beside one of those, an int and its NULL are bigints.
        assert_eq!((number_oid(Some("7"), Some(&BIGINT), true), number_oid(None, Some(&BIGINT), true)), (20, 20));
    }

    #[test]
    fn only_plain_reads_run_again() {
        assert!(is_plain_select("SELECT a FROM t"));
        assert!(!is_plain_select("SELECT a FROM t FOR UPDATE"));
        assert!(!is_plain_select("INSERT INTO t SELECT 1"));
        assert!(!is_plain_select("WITH x AS (DELETE FROM t RETURNING a) SELECT a FROM x"));
        assert!(calls_volatile("SELECT nextval('s'), a FROM t"));
        assert!(calls_volatile("SELECT gen_random_uuid()"));
        assert!(!calls_volatile("SELECT a FROM t"));
        for n in ["0", "-12", "3.50", ".5", "1e-3", "+7"] {
            assert!(is_plain_number(n), "{n}");
        }
        for n in ["", "-", "1e", "0x10", "1 OR 1=1", "NaN", "1.2.3"] {
            assert!(!is_plain_number(n), "{n}");
        }
    }
}

#[cfg(test)]
mod tool_tests {
    use super::*;

    /// Mutation: a word dropped from the first test leaves a tool's read
    /// without the views; one too many makes every statement pay for them.
    #[test]
    fn only_the_catalogues_readers_read_the_catalogue() {
        assert_eq!(Wants::of("select id, name from orders where id = 1"), Wants::default());
        assert_eq!(Wants::of("insert into orders values (1, 'x')"), Wants::default());
        assert!(Wants::of("select * from information_schema.views").views);
        assert!(!Wants::of("select * from sys.views").columns);
        assert!(Wants::of("select * from sys.columns").columns);
        assert!(Wants::of("exec sp_who2").sessions);
        assert!(Wants::of("select * from sys.database_principals").roles);
        // Mutation: any text with `sys` or `sp_` in it a reader, which made
        // an ordinary INSERT read the views and the permissions first.
        for sql in [
            "insert into t values (sysdatetime(), sysutcdatetime(), sysdatetimeoffset(), system_user)",
            "select system_id, msys from t where wasp_1 = 2",
            "exec sp_executesql n'select 1'",
            "exec sp_getapplock @resource = 'r'",
        ] {
            assert_eq!(Wants::of(sql), Wants::default(), "{sql}");
        }
        // Mutation: `sys.` alone looked for, which leaves these without the
        // views and the permissions.
        for sql in ["select * from [sys].[views]", "select * from sys . views", "select * from sys/**/.views", "select * from sysobjects", "select * from master..sysobjects"] {
            assert!(Wants::of(sql).views, "{sql}");
        }
    }

    /// Mutation: a line sent whole, longer than its column says.
    #[test]
    fn a_definition_is_sent_in_rows_of_255() {
        assert_eq!(text_rows("ab\n"), ["ab\n"]);
        let line = "x".repeat(254) + "\u{1F600}" + &"y".repeat(300);
        let rows = text_rows(&line);
        assert!(rows.iter().all(|r| r.encode_utf16().count() <= 255), "{rows:?}");
        assert_eq!(rows.concat(), line);
        assert_eq!(rows.len(), 3);
    }

    /// Mutation: a leap day off by one.
    #[test]
    fn a_time_is_written_in_utc() {
        let at = |ms: u64| utc_text(std::time::UNIX_EPOCH + std::time::Duration::from_millis(ms));
        assert_eq!(at(0), "1970-01-01 00:00:00.000");
        assert_eq!(at(951_782_400_005), "2000-02-29 00:00:00.005");
        assert_eq!(at(1_735_689_599_999), "2024-12-31 23:59:59.999");
        assert_eq!(at(1_709_251_200_000), "2024-03-01 00:00:00.000");
    }

    /// The statement `sp_describe_first_result_set` describes. Mutation:
    /// taking the first statement describes a DECLARE.
    #[test]
    fn the_first_query_of_a_batch_is_found() {
        let first = |sql: &str| {
            let tokens = lex::lex(sql).unwrap_or_else(|e| panic!("{}", e.0));
            let stmts = translate::parse_batch(&tokens).unwrap_or_else(|e| panic!("{}", e.message));
            first_query(&stmts).map(crate::sqlcompat::render_text)
        };
        assert_eq!(first("DECLARE @a int; SET @a = 1; SELECT 1 AS a").as_deref(), Some("SELECT 1 AS a"));
        assert_eq!(first("IF 1 = 1 SELECT 2 AS b ELSE SELECT 3 AS c").as_deref(), Some("SELECT 2 AS b"));
        assert_eq!(first("DECLARE @a int; SELECT @a = 1"), None);
        assert_eq!(first("DELETE FROM t WHERE a = 1"), None);
    }

    /// Mutation: a part out of its range carried into the next one.
    #[test]
    fn a_wait_reads_a_time_of_day() {
        for (text, dated, want) in [
            ("00:00:05", false, Some(5.0)),
            ("0:1", false, Some(60.0)),
            (" 13:30 ", false, Some(48_600.0)),
            ("00:00:00.250", false, Some(0.25)),
            ("00:00:01:500", false, Some(1.5)),
            ("12:00 AM", false, Some(0.0)),
            ("1:05pm", false, Some(47_100.0)),
            ("1900-01-01 00:00:02.000", true, Some(2.0)),
            ("1900-01-01 00:00:02", false, None),
            ("24:00", false, None),
            ("00:60", false, None),
            ("13:00 PM", false, None),
            ("5", false, None),
            ("-1", false, None),
            ("00:+1", false, None),
            ("", true, None),
        ] {
            assert_eq!(time_of_day(text, dated), want, "{text}");
        }
    }

    /// Mutation: counting from 0, or to the end of the text.
    #[test]
    fn a_statements_line_counts_from_one() {
        let text = "SELECT 1\nSELECT 1/0\n";
        assert_eq!(line_at(text, 0), 1);
        assert_eq!(line_at(text, 9), 2);
        assert_eq!(line_at(text, 999), 3);
    }
}
