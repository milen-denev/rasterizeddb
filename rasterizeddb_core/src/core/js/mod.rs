//! PREVIEW: functions written in JavaScript.
//!
//! `CREATE FUNCTION f(a int, b text) RETURNS text LANGUAGE javascript AS $$
//! return b.repeat(a) $$` stores the body as any routine's is
//! (`rql::functions`). A JavaScript body cannot be inlined as SQL, so a call
//! is rewritten to the internal function [`CALL_FUNCTION`]:
//!
//! ```text
//! f(x, y)  →  CAST(__rdb_js('t--', '<hex>', CAST((x) AS int), CAST((y) AS text)) AS text)
//! ```
//!
//! The first argument is the shape ([`shape`]): how the result is read, then
//! how each argument is bound. The second is the function itself, hex so
//! that no pass over the statement's text reads JavaScript as SQL
//! ([`encode_source`]): its name, its parameters and its body. The call is
//! self-contained: a statement text kept somewhere (a view, a prepared
//! statement) runs with no catalogue read and no registry to outlive.
//!
//! # Running
//!
//! QuickJS-ng (the `rquickjs` crate), an interpreter in C, and never in the
//! server's own process: a fault in it would be the end of every session, or
//! hand the data directory to whoever wrote the function. It runs in worker
//! processes, this executable started again with one hidden argument
//! ([`run_if_asked`]).
//!
//! | Module | What |
//! |---|---|
//! | `wire` | what server and worker say to each other |
//! | `values` | SQL values as arguments, answers as SQL values (server) |
//! | `pool` | starts, lends and stops workers (server) |
//! | `worker` | the worker's `main`, and how it gives up its rights |
//! | `engine` | the interpreter (worker) |
//!
//! A worker serves one database and role and has a new runtime for every
//! statement, so what a function leaves in its globals is seen by the later
//! calls of its statement at most. In a runtime each function has a context
//! of its own: one cannot change the built-ins another sees.
//!
//! # Limits
//!
//! - `js.memory_limit_mb`: what a worker's runtime may hold; its process,
//!   three times that and 32 MB.
//! - `js.timeout_ms`: how long one call may run. The interpreter stops an
//!   ordinary loop by itself; one inside native code ends with its process a
//!   quarter of a second later. The statement's own cancel signal
//!   (`statement_timeout`, a `CancelRequest`) stops it too.
//! - `js.workers`: how many processes there are at most.
//! - No file, socket, timer or module: a function computes over its
//!   arguments and nothing else. An `async` function's promise is run to
//!   its end by its own microtasks.
//!
//! # Values
//!
//! | SQL                         | JavaScript                                   |
//! |-----------------------------|----------------------------------------------|
//! | NULL                        | `null`                                       |
//! | boolean                     | boolean                                      |
//! | smallint, integer, real, double precision | number                         |
//! | bigint                      | number when exact as one (±2^53), else BigInt |
//! | numeric                     | number when of 15 digits or fewer, else string |
//! | json, jsonb                 | the parsed value                             |
//! | anything else               | string, as the value prints                  |
//!
//! A result is read as the function's return type: a boolean, an integer
//! (a number with a fraction is refused, not rounded), a float, JSON
//! (`JSON.stringify`), an array, bytes, or text that the return type then
//! reads. `undefined` and `null` are NULL.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

#[cfg(feature = "js_functions")]
mod engine;
#[cfg(feature = "js_functions")]
mod pool;
#[cfg(feature = "js_functions")]
mod values;
#[cfg(feature = "js_functions")]
mod wire;
#[cfg(feature = "js_functions")]
mod worker;

/// The internal function a call of a JavaScript function is rewritten to.
pub const CALL_FUNCTION: &str = "__rdb_js";

/// The argument that makes this executable a worker ([`run_if_asked`]).
pub const WORKER_ARGUMENT: &str = "__js-worker";

/// What `CREATE FUNCTION` tells its client while this is a preview.
pub const PREVIEW_NOTICE: &str =
    "JavaScript functions are a preview feature: their behaviour may change between releases";

static ENABLED: AtomicBool = AtomicBool::new(false);
static MEMORY_LIMIT_MB: AtomicU64 = AtomicU64::new(16);
static TIMEOUT_MS: AtomicU64 = AtomicU64::new(5_000);
static WORKERS: AtomicU64 = AtomicU64::new(0);
/// Calls made, for the metrics.
pub static CALLS: AtomicU64 = AtomicU64::new(0);

/// The sources this server may run, by SHA-256 of their hex: those of the
/// functions in a catalogue, noted as a call of one is written
/// ([`register`]). A call that carries any other source was written by a
/// client by hand and is refused, so JavaScript runs only through
/// `CREATE FUNCTION` and what it checks.
static REGISTERED: std::sync::LazyLock<dashmap::DashSet<[u8; 32]>> = std::sync::LazyLock::new(dashmap::DashSet::new);

/// Notes `source` ([`encode_source`]) as a catalogue function's.
pub fn register(source: &str) {
    let key = crate::core::fips::sha256(source.as_bytes());
    if !REGISTERED.contains(&key) {
        REGISTERED.insert(key);
    }
}

/// [`register`] for a routine read from the catalogue: also under the
/// parameter names 1.2.9 gave a quoted name with a space, and with none where
/// the only parameter has no name, which a call kept in a view's text since
/// then carries.
pub fn register_routine(name: &str, arg_names: &[String], body: &str) {
    let source = encode_source(name, arg_names, body);
    register(&source);
    if arg_names.iter().any(|n| crate::core::sql_scan::shown_spaces(n) != n.as_str()) {
        register(&hex_source(name, &parameter_list(arg_names, false), body));
    }
    if arg_names.len() == 1 && arg_names[0].is_empty() {
        register(&hex_source(name, "", body));
    }
}

#[cfg(feature = "js_functions")]
fn registered(source: &[u8]) -> bool {
    REGISTERED.contains(&crate::core::fips::sha256(source))
}

/// Whether this build has the engine (feature `js_functions`).
pub const fn built() -> bool {
    cfg!(feature = "js_functions")
}

// --- The worker processes, for the rest of the server ----------------------

/// First in `main`, before anything else. Started as a worker
/// ([`WORKER_ARGUMENT`]) the process becomes one, and this never returns.
/// Otherwise it notes that this executable can be a worker, which a call of
/// a JavaScript function then starts, and returns at once.
pub fn run_if_asked() {
    #[cfg(feature = "js_functions")]
    {
        if std::env::args_os().nth(1).is_some_and(|a| a == WORKER_ARGUMENT) {
            worker::serve();
        }
        pool::arm();
    }
}

/// Names the program that is a worker when started with `args`, for a test
/// whose own executable is not the server's.
#[doc(hidden)]
pub fn use_program(program: std::path::PathBuf, args: Vec<std::ffi::OsString>) {
    #[cfg(feature = "js_functions")]
    pool::use_program(program, args);
    #[cfg(not(feature = "js_functions"))]
    let _ = (program, args);
}

/// Makes this process a worker if a pool started it, and returns otherwise:
/// the body of the `#[test]` that a test binary's workers run.
#[doc(hidden)]
pub fn worker_of_a_test() {
    #[cfg(feature = "js_functions")]
    if std::env::var_os("RDB_JS_WORKER").is_some() {
        worker::serve();
    }
}

/// Tells whose a statement is before it runs: its database and the role it
/// acts as, which decide the worker its JavaScript runs in. Nothing while
/// `js.enabled` is off.
pub fn begin_statement(signal: &std::sync::Arc<crate::core::cancel::StatementCancel>, database: u64, role: &str) {
    #[cfg(feature = "js_functions")]
    if enabled() {
        pool::begin_statement(signal, database, role);
    }
    #[cfg(not(feature = "js_functions"))]
    let _ = (signal, database, role);
}

/// Ends every worker: the server is about to. A later call starts one again.
pub fn stop() {
    #[cfg(feature = "js_functions")]
    pool::stop();
}

/// Ends the workers that answer nothing now; how many there were. For the
/// memory guard, before it ends a statement.
pub fn drop_idle() -> usize {
    #[cfg(feature = "js_functions")]
    return pool::drop_idle();
    #[cfg(not(feature = "js_functions"))]
    0
}

/// What the workers hold in memory of their own, as last looked at.
pub fn resident_bytes() -> u64 {
    #[cfg(feature = "js_functions")]
    return pool::resident_bytes();
    #[cfg(not(feature = "js_functions"))]
    0
}

/// The workers there are, and how many were ended for what.
#[derive(Debug, Clone, Copy, Default)]
pub struct WorkerStats {
    pub workers: u64,
    pub ended_time: u64,
    pub ended_statement: u64,
    pub ended_memory: u64,
    pub ended_crash: u64,
}

pub fn worker_stats() -> WorkerStats {
    #[cfg(feature = "js_functions")]
    return pool::stats();
    #[cfg(not(feature = "js_functions"))]
    WorkerStats::default()
}

/// The workers' process ids, for tests.
#[doc(hidden)]
pub fn worker_pids() -> Vec<u32> {
    #[cfg(feature = "js_functions")]
    return pool::pids();
    #[cfg(not(feature = "js_functions"))]
    Vec::new()
}

// --- Settings ---------------------------------------------------------------

/// `js.enabled`: off (the default while this is a preview), a JavaScript
/// function can be neither created nor called.
pub fn enabled() -> bool {
    built() && ENABLED.load(Ordering::Relaxed)
}

pub fn set_enabled(on: bool) {
    ENABLED.store(on, Ordering::Relaxed);
}

/// `js.memory_limit_mb`: what one worker's runtime may hold; 0 is no limit.
pub fn memory_limit_mb() -> u64 {
    MEMORY_LIMIT_MB.load(Ordering::Relaxed)
}

/// From the next call: a worker started with another limit is not used
/// again.
pub fn set_memory_limit_mb(mb: u64) {
    MEMORY_LIMIT_MB.store(mb, Ordering::Relaxed);
}

/// `js.timeout_ms`: how long one call may run; 0 is no limit of its own.
pub fn timeout_ms() -> u64 {
    TIMEOUT_MS.load(Ordering::Relaxed)
}

pub fn set_timeout_ms(ms: u64) {
    TIMEOUT_MS.store(ms, Ordering::Relaxed);
}

/// `js.workers` as set; 0 leaves it to [`workers`].
pub fn workers_setting() -> u64 {
    WORKERS.load(Ordering::Relaxed)
}

pub fn set_workers(n: u64) {
    WORKERS.store(n, Ordering::Relaxed);
}

/// The most worker processes at once: `js.workers`, or twice the cores, from
/// 4 to 64.
pub fn workers() -> usize {
    static CORES: std::sync::LazyLock<usize> =
        std::sync::LazyLock::new(|| std::thread::available_parallelism().map_or(2, std::num::NonZero::get));
    match workers_setting() {
        0 => (*CORES * 2).clamp(4, 64),
        n => n as usize,
    }
}

/// Whether `language` (lowercase) names JavaScript in `CREATE FUNCTION`.
pub fn is_language(language: &str) -> bool {
    matches!(language, "javascript" | "js")
}

/// The language a JavaScript routine is stored under.
pub const LANGUAGE: &str = "javascript";

/// Why a JavaScript function cannot be created or called here, if it cannot.
pub fn refusal() -> Option<(&'static str, String)> {
    if !built() {
        return Some(("0A000", "JavaScript functions are not built into this server (feature js_functions)".to_string()));
    }
    if !enabled() {
        return Some((
            "0A000",
            "JavaScript functions are a preview feature and are turned off: SET CONFIG js.enabled = on".to_string(),
        ));
    }
    #[cfg(feature = "js_functions")]
    if !pool::can_start() {
        return Some((
            "0A000",
            "JavaScript functions need a worker process: call rasterizeddb_embedded::js_worker() first in main".to_string(),
        ));
    }
    None
}

// --- The call as SQL text carries it ----------------------------------------

/// How a value of SQL type `ty` (as `functions::type_text` keeps it) is read
/// from JavaScript: a letter of [`shape`]. `None` for a type that is not one
/// of the engine's own: an enum, a domain, a table.
fn letter_of(ty: &str) -> Option<u8> {
    if ty.contains('[') {
        return Some(b'v');
    }
    let base = ty.split('(').next().unwrap_or(ty).trim();
    Some(match base {
        "boolean" | "bool" => b'b',
        "smallint" | "int2" | "integer" | "int" | "int4" => b'i',
        "bigint" | "int8" => b'l',
        "real" | "float4" | "double precision" | "float8" | "float" => b'd',
        "json" | "jsonb" => b'j',
        "bytea" => b'x',
        _ => match base.split(' ').next().unwrap_or(base) {
            "text" | "varchar" | "character" | "char" | "bpchar" | "name" | "citext" | "numeric" | "decimal" | "money"
            | "date" | "time" | "timetz" | "timestamp" | "timestamptz" | "interval" | "uuid" | "inet" | "cidr"
            | "macaddr" | "macaddr8" | "bit" | "varbit" | "point" | "line" | "lseg" | "box" | "path" | "polygon"
            | "circle" | "int4range" | "int8range" | "numrange" | "tsrange" | "tstzrange" | "daterange" | "vector"
            | "halfvec" | "sparsevec" | "tsvector" | "tsquery" | "oid" | "xml" | "void" => b't',
            _ => return None,
        },
    })
}

/// How a call reads its function's result and binds its arguments: the first
/// argument of [`CALL_FUNCTION`]. `return_type` and `arg_types` are as
/// `functions::type_text` keeps them.
///
/// `<result><flags>:<arguments>`, and for a set `:<rows>` ([`row_columns`]).
///
/// - Result: `b` boolean, `i` integer of 32 bits or fewer, `l` bigint, `d` a
///   float, `j` JSON, `v` an array (as an array literal), `x` bytea, `a` a
///   set-returning function's array of rows, `t` text for the return type to
///   read. A trigger's: `r` a row, `n` nothing.
/// - Flags: `s` strict (a NULL argument answers NULL, uncalled), `i`
///   immutable (a call with the arguments of the one before it answers as it
///   did).
/// - Argument: `j` parsed as JSON, `z` an instant, shown with its offset,
///   `-` by the value's own type.
///
/// 1.2.9 reads a result letter it does not know as `t`, an argument letter
/// as `-`, and ignores what follows the arguments: a text stored by this
/// release still runs there.
pub fn shape(return_type: &str, arg_types: &[String], attributes: Attributes) -> String {
    let mut out = String::with_capacity(4 + arg_types.len());
    out.push(if attributes.rows { 'a' } else { char::from(letter_of(return_type).unwrap_or(b't')) });
    if attributes.strict {
        out.push('s');
    }
    if attributes.immutable {
        out.push('i');
    }
    out.push(':');
    for t in arg_types {
        let t = t.trim();
        out.push(if letter_of(t) == Some(b'j') {
            'j'
        } else if !t.contains('[')
            && (t.starts_with("timestamptz") || t.starts_with("timestamp") && t.ends_with(" with time zone"))
        {
            'z'
        } else {
            '-'
        });
    }
    if attributes.rows {
        out.push(':');
        out.push_str(&row_columns(return_type));
    }
    out
}

/// How a set-returning function's rows are read: `=<letter>` for a set of
/// one type, `<letter><hex of the name>,…` for the columns of a `RETURNS
/// TABLE (…)`. `=o` for a name that is no type of the engine's: an object is
/// a table's row, anything else a value.
fn row_columns(return_type: &str) -> String {
    let columns = return_type.strip_prefix("table(").map(|list| list.strip_suffix(')').unwrap_or(list));
    let Some(list) = columns else {
        return format!("={}", char::from(letter_of(return_type).unwrap_or(b'o')));
    };
    let mut out = String::new();
    for piece in crate::core::sql_scan::split_top_level(list, b',') {
        let piece = piece.trim();
        if piece.is_empty() {
            continue;
        }
        let end = if piece.starts_with('"') {
            crate::core::sql_scan::quoted_end(piece.as_bytes(), 0, b'"')
        } else {
            piece.find(char::is_whitespace).unwrap_or(piece.len())
        };
        let (name, ty) = piece.split_at(end);
        // As `functions::parameters` reads it: the name its SQL looks for.
        let name = match name.strip_prefix('"').and_then(|n| n.strip_suffix('"')) {
            Some(quoted) => quoted.replace("\"\"", "\""),
            None => name.to_ascii_lowercase(),
        };
        if !out.is_empty() {
            out.push(',');
        }
        out.push(char::from(letter_of(ty.trim()).unwrap_or(b't')));
        push_hex(&mut out, name.as_bytes());
    }
    out
}

fn push_hex(out: &mut String, bytes: &[u8]) {
    for b in bytes {
        out.push(char::from(b"0123456789abcdef"[usize::from(b >> 4)]));
        out.push(char::from(b"0123456789abcdef"[usize::from(b & 15)]));
    }
}

/// The bytes [`push_hex`] wrote.
#[cfg(any(feature = "js_functions", test))]
fn unhex(hex: &[u8]) -> Option<Vec<u8>> {
    let digit = |b: u8| match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        _ => None,
    };
    if hex.len() % 2 != 0 {
        return None;
    }
    hex.chunks_exact(2).map(|pair| Some(digit(pair[0])? << 4 | digit(pair[1])?)).collect()
}

/// What of a function's declaration a call acts on ([`shape`]).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Attributes {
    /// `STRICT` / `RETURNS NULL ON NULL INPUT`.
    pub strict: bool,
    /// `IMMUTABLE`.
    pub immutable: bool,
    /// A set-returning function: the result is an array, a row an element.
    pub rows: bool,
}

/// The parameters a trigger function's body sees, in order.
pub const TRIGGER_PARAMETERS: &[&str] =
    &["NEW", "OLD", "TG_OP", "TG_NAME", "TG_TABLE_NAME", "TG_WHEN", "TG_LEVEL", "TG_ARGV"];

/// What a trigger sees of the write it was fired by.
pub struct TriggerCall<'a> {
    /// The trigger function's name and body.
    pub function: &'a str,
    pub body: &'a str,
    /// The rows as JSON objects, `None` where there is none.
    pub new: Option<String>,
    pub old: Option<String>,
    /// `INSERT`, `UPDATE`, `DELETE`, `TRUNCATE`.
    pub op: &'a str,
    pub name: &'a str,
    pub table: &'a str,
    /// `BEFORE`, `AFTER`, `INSTEAD OF`.
    pub when: &'a str,
    /// `ROW`, `STATEMENT`.
    pub level: &'a str,
    pub args: &'a [String],
}

/// The function as the second argument of [`CALL_FUNCTION`] carries it: hex
/// of its name, its parameters (comma-separated; `$n` for one with no name,
/// which is an identifier in JavaScript) and its body, a line each.
pub fn encode_source(name: &str, arg_names: &[String], body: &str) -> String {
    hex_source(name, &parameter_list(arg_names, true), body)
}

fn hex_source(name: &str, params: &str, body: &str) -> String {
    let text = format!("{}\n{}\n{}", name.replace('\n', " "), params, body);
    let mut out = String::with_capacity(text.len() * 2);
    push_hex(&mut out, text.as_bytes());
    out
}

/// `shown`: a space in a quoted name, which the catalogue spells as
/// `sql_scan::SPACE_IN_NAME`, is one, and the name no identifier.
fn parameter_list(arg_names: &[String], shown: bool) -> String {
    arg_names
        .iter()
        .enumerate()
        .map(|(i, n)| {
            let as_written = if shown { crate::core::sql_scan::shown_spaces(n) } else { n.as_str().into() };
            if is_js_identifier(&as_written) { n.clone() } else { format!("${}", i + 1) }
        })
        .collect::<Vec<_>>()
        .join(",")
}

/// A parameter name that can stand as a JavaScript parameter as written. A
/// quoted SQL name that cannot (`"my arg"`) is `$n` in the body.
fn is_js_identifier(name: &str) -> bool {
    let mut chars = name.chars();
    chars.next().is_some_and(|c| c.is_ascii_alphabetic() || c == '_' || c == '$')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '$')
        && !RESERVED.contains(&name)
}

/// JavaScript's reserved words: a parameter of such a name is `$n`.
const RESERVED: &[&str] = &[
    "arguments", "await", "break", "case", "catch", "class", "const", "continue", "debugger", "default", "delete", "do",
    "else", "enum", "eval", "export", "extends", "false", "finally", "for", "function", "if", "implements", "import",
    "in", "instanceof", "interface", "let", "new", "null", "package", "private", "protected", "public", "return",
    "static", "super", "switch", "this", "throw", "true", "try", "typeof", "var", "void", "while", "with", "yield",
];

/// The name, parameters and body [`encode_source`] wrote.
#[cfg(any(feature = "js_functions", test))]
fn decode_source(hex: &[u8]) -> Result<(String, String, String), String> {
    let bad = || "a JavaScript call's source could not be read".to_string();
    let text = String::from_utf8(unhex(hex).ok_or_else(bad)?).map_err(|_| bad())?;
    let mut parts = text.splitn(3, '\n');
    match (parts.next(), parts.next(), parts.next()) {
        (Some(name), Some(params), Some(body)) => Ok((name.to_string(), params.to_string(), body.to_string())),
        _ => Err(bad()),
    }
}

/// The function a call is of.
#[cfg(feature = "js_functions")]
enum Source<'a> {
    /// As [`CALL_FUNCTION`] carries it, hex.
    Routine(&'a [u8]),
    /// A trigger's, which the engine calls itself.
    Trigger { name: &'a str, body: &'a str },
}

#[cfg(feature = "js_functions")]
impl Source<'_> {
    /// What a worker's compiled functions are found by.
    fn key(&self) -> std::borrow::Cow<'_, [u8]> {
        match self {
            Source::Routine(hex) => (*hex).into(),
            // No hex text begins so.
            Source::Trigger { name, body } => format!("trigger\n{name}\n{body}").into_bytes().into(),
        }
    }

    /// For an error that only the server can write.
    fn name(&self) -> String {
        match self {
            Source::Routine(hex) => decode_source(hex).map_or_else(|_| "?".to_string(), |(name, ..)| name),
            Source::Trigger { name, .. } => name.to_string(),
        }
    }

    /// What a worker compiles. A source that is no catalogue function's is
    /// refused here, before a worker sees it.
    fn definition(&self) -> Result<wire::Definition, String> {
        match self {
            Source::Routine(hex) => {
                if !registered(hex) {
                    return Err(format!("{CALL_FUNCTION} is internal: call a JavaScript function by its name"));
                }
                let (name, params, body) = decode_source(hex)?;
                Ok(wire::Definition { trigger: false, name, params, body })
            }
            Source::Trigger { name, body } => Ok(trigger_definition(name, body)),
        }
    }
}

#[cfg(feature = "js_functions")]
fn trigger_definition(name: &str, body: &str) -> wire::Definition {
    wire::Definition { trigger: true, name: name.to_string(), params: TRIGGER_PARAMETERS.join(","), body: body.to_string() }
}

#[cfg(not(feature = "js_functions"))]
const NOT_BUILT: &str = "JavaScript functions are not built into this server (feature js_functions)";

/// `body` as a function of `arg_names` compiles: `CREATE FUNCTION`'s check,
/// so a syntax error is the creator's and not each caller's.
pub fn check(name: &str, arg_names: &[String], body: &str) -> Result<(), String> {
    #[cfg(feature = "js_functions")]
    {
        pool::check(&wire::Definition {
            trigger: false,
            name: name.to_string(),
            params: parameter_list(arg_names, true),
            body: body.to_string(),
        })
    }
    #[cfg(not(feature = "js_functions"))]
    {
        let _ = (name, arg_names, body);
        Err(NOT_BUILT.to_string())
    }
}

/// [`check`] for a trigger function's body: compiled as a call of it is.
pub fn check_trigger(name: &str, body: &str) -> Result<(), String> {
    #[cfg(feature = "js_functions")]
    {
        pool::check(&trigger_definition(name, body))
    }
    #[cfg(not(feature = "js_functions"))]
    {
        let _ = (name, body);
        Err(NOT_BUILT.to_string())
    }
}

// --- Calls --------------------------------------------------------------------

/// The last call of an `IMMUTABLE` function on this thread, and what it
/// answered. One, and small: it is held by the server, outside every limit
/// a function has. Of one statement, as the globals are.
#[cfg(feature = "js_functions")]
struct Last {
    statement: u64,
    shape: Box<[u8]>,
    source: Box<[u8]>,
    args: Vec<crate::core::rql::expr::Value>,
    answer: crate::core::rql::expr::Value,
}

/// The most a kept call's arguments and answer take together, and its
/// function's text.
#[cfg(feature = "js_functions")]
const KEPT_VALUES: usize = 4 * 1024;
#[cfg(feature = "js_functions")]
const KEPT_SOURCE: usize = 64 * 1024;

#[cfg(feature = "js_functions")]
thread_local! {
    static LAST: std::cell::RefCell<Option<Last>> = const { std::cell::RefCell::new(None) };
}

/// [`CALL_FUNCTION`] over its evaluated arguments: the shape, the source,
/// then the function's own arguments. The source must be a catalogue
/// function's ([`register`]).
pub fn call(args: &[crate::core::rql::expr::Value]) -> Result<crate::core::rql::expr::Value, String> {
    use crate::core::rql::expr::Value;
    if let Some((_, message)) = refusal() {
        return Err(message);
    }
    let (Some(Value::Data { bytes: shape, .. }), Some(Value::Data { bytes: source, .. })) = (args.first(), args.get(1)) else {
        return Err("a JavaScript call's source could not be read".to_string());
    };
    let args = &args[2..];
    let mut parts = shape.splitn(3, |b| *b == b':');
    let (how, letters, rows) =
        (parts.next().unwrap_or_default(), parts.next().unwrap_or_default(), parts.next().unwrap_or_default());
    let letter = how.first().copied().unwrap_or(b't');
    let flags = how.get(1..).unwrap_or_default();
    if flags.contains(&b's') && args.iter().any(Value::is_null) {
        return Ok(Value::Null);
    }
    #[cfg(feature = "js_functions")]
    {
        CALLS.fetch_add(1, Ordering::Relaxed);
        let size = |v: &Value| match v {
            Value::Null => 0,
            Value::Data { bytes, .. } => bytes.len(),
        };
        let statement = if flags.contains(&b'i') { crate::core::cancel::statement_id() } else { None };
        if let Some(statement) = statement {
            let kept = LAST.with_borrow(|last| {
                last.as_ref()
                    .filter(|l| l.statement == statement && *l.shape == **shape && *l.source == **source && l.args == args)
                    .map(|l| l.answer.clone())
            });
            if let Some(answer) = kept {
                return Ok(answer);
            }
        }
        let bound = args
            .iter()
            .enumerate()
            .map(|(i, arg)| values::to_arg(arg, letters.get(i).copied().unwrap_or(b'-')))
            .collect::<Result<Vec<_>, _>>();
        let function = Source::Routine(source);
        let bound = bound.map_err(|e| format!("javascript function {}: {e}", function.name()))?;
        let mut call = wire::Call {
            function: 0,
            timeout_ms: 0,
            letter,
            rows: String::from_utf8_lossy(rows).into_owned(),
            args: bound,
        };
        let answer = values::from_answer(pool::call(&function, &mut call)?, letter);
        if let Some(statement) = statement
            && source.len() <= KEPT_SOURCE
            && args.iter().map(size).sum::<usize>() + size(&answer) <= KEPT_VALUES
        {
            LAST.set(Some(Last {
                statement,
                shape: shape.as_slice().into(),
                source: source.as_slice().into(),
                args: args.to_vec(),
                answer: answer.clone(),
            }));
        }
        Ok(answer)
    }
    #[cfg(not(feature = "js_functions"))]
    {
        let _ = (letter, letters, rows, source);
        Err(NOT_BUILT.to_string())
    }
}

/// What a trigger function made of the row it was fired for.
#[derive(Debug, Clone, PartialEq)]
pub enum TriggerRow {
    /// It returned `null`: the row is skipped.
    Skip,
    /// It returned something that is neither a row nor `null`.
    NotARow,
    /// The members that are not what they were in `NEW` (in `OLD`, for a
    /// delete) when it was handed in. A column not among them keeps the value
    /// it had, which is not the one JavaScript saw: a timestamp's places, a
    /// numeric's scale and a large document's text do not pass through it.
    Row(Vec<ChangedMember>),
}

#[derive(Debug, Clone, PartialEq)]
pub struct ChangedMember {
    /// As the body names it: a space is a space.
    pub name: String,
    /// The value as text for any column to read, a document as its JSON;
    /// `None` for NULL. All the digits of an integer, `NaN` and `Infinity`
    /// by their names.
    pub text: Option<String>,
    /// And as JSON, for a `json` or `jsonb` column: `"a"` where `text` is `a`.
    pub json: String,
    /// It is what `OLD` has there (`NEW.at = OLD.at`): the column takes the
    /// old row's own value, not this text of it.
    pub same_as_old: bool,
}

/// Runs a trigger function. A body that returns nothing answers `NEW` as the
/// body left it (`OLD` for a delete). What the function of an `AFTER` or a
/// statement trigger returns is not looked at: the row is unchanged.
pub fn call_trigger_row(call: &TriggerCall<'_>) -> Result<TriggerRow, String> {
    if let Some((_, message)) = refusal() {
        return Err(message);
    }
    #[cfg(feature = "js_functions")]
    {
        use wire::Arg;
        CALLS.fetch_add(1, Ordering::Relaxed);
        let document = |d: &Option<String>| d.clone().map_or(Arg::Null, Arg::Json);
        let text = |s: &str| Arg::Text(s.to_string());
        let read = !call.when.eq_ignore_ascii_case("AFTER") && call.level.eq_ignore_ascii_case("ROW");
        let mut request = wire::Call {
            function: 0,
            timeout_ms: 0,
            letter: if read { b'r' } else { b'n' },
            rows: String::new(),
            args: vec![
                document(&call.new),
                document(&call.old),
                text(call.op),
                text(call.name),
                text(call.table),
                text(call.when),
                text(call.level),
                Arg::Json(serde_json::to_string(call.args).unwrap_or_else(|_| "[]".to_string())),
            ],
        };
        let answer = pool::call(&Source::Trigger { name: call.function, body: call.body }, &mut request)?;
        Ok(match answer {
            Arg::Json(changed) => TriggerRow::Row(changed_members(call.function, &changed)?),
            Arg::Bool(_) => TriggerRow::NotARow,
            _ if read => TriggerRow::Skip,
            _ => TriggerRow::Row(Vec::new()),
        })
    }
    #[cfg(not(feature = "js_functions"))]
    Err(NOT_BUILT.to_string())
}

/// The members a worker answered for a trigger's row (`engine::trigger_row`).
/// Read as if an attacker wrote them: what JSON escapes is a NUL once read,
/// and no column holds one.
#[cfg(feature = "js_functions")]
fn changed_members(function: &str, changed: &str) -> Result<Vec<ChangedMember>, String> {
    let unreadable = |why: &dyn std::fmt::Display| format!("javascript function {function}: its row could not be read: {why}");
    let members =
        serde_json::from_str::<Vec<(String, Option<String>, String, bool)>>(changed).map_err(|e| unreadable(&e))?;
    let has_nul = |text: &str| text.contains('\0');
    if members.iter().any(|(name, text, json, _)| has_nul(name) || text.as_deref().is_some_and(has_nul) || has_nul(json)) {
        return Err(unreadable(&"it has a NUL character"));
    }
    Ok(members.into_iter().map(|(name, text, json, same_as_old)| ChangedMember { name, text, json, same_as_old }).collect())
}

/// [`call_trigger_row`] with the row as a JSON object of the changed members:
/// `Ok(None)` when the row is skipped, `false` for what is no row. A value is
/// a string of its text, so that reading the JSON loses no digit of it.
pub fn call_trigger(call: &TriggerCall<'_>) -> Result<Option<String>, String> {
    use serde_json::Value as J;
    let members = match call_trigger_row(call)? {
        TriggerRow::Skip => return Ok(None),
        TriggerRow::NotARow => return Ok(Some("false".to_string())),
        TriggerRow::Row(members) => members,
    };
    let object: serde_json::Map<String, J> = members
        .into_iter()
        .map(|m| {
            let value = match (m.text, m.json.as_str()) {
                (None, _) => J::Null,
                (_, "true") => J::Bool(true),
                (_, "false") => J::Bool(false),
                (Some(text), _) => J::String(text),
            };
            (m.name, value)
        })
        .collect();
    Ok(Some(J::Object(object).to_string()))
}

#[cfg(all(test, feature = "js_functions"))]
mod tests {
    use super::*;
    use crate::core::db_type::DbType;
    use crate::core::rql::expr::Value;

    /// The knobs are the process's: the tests that change them run one at a
    /// time.
    static KNOBS: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

    /// This test binary as a worker: what the pool starts for the tests here.
    #[test]
    fn js_worker_process() {
        worker_of_a_test();
    }

    /// The knobs held, JavaScript on, and this binary for its workers.
    fn ready() -> parking_lot::MutexGuard<'static, ()> {
        let knobs = KNOBS.lock();
        use_program(
            std::env::current_exe().unwrap(),
            ["core::js::tests::js_worker_process", "--exact", "--nocapture", "--test-threads=1"].map(Into::into).to_vec(),
        );
        set_enabled(true);
        knobs
    }

    fn text(s: &str) -> Value {
        Value::Data { bytes: s.as_bytes().to_vec(), db_type: DbType::STRING }
    }
    fn int(v: i32) -> Value {
        Value::Data { bytes: v.to_le_bytes().to_vec(), db_type: DbType::I32 }
    }
    fn big(v: i64) -> Value {
        Value::Data { bytes: v.to_le_bytes().to_vec(), db_type: DbType::I64 }
    }
    fn float(v: f64) -> Value {
        Value::Data { bytes: v.to_le_bytes().to_vec(), db_type: DbType::F64 }
    }
    fn shown(v: &Value) -> String {
        match v {
            Value::Null => "NULL".to_string(),
            Value::Data { bytes, db_type: DbType::STRING } => String::from_utf8_lossy(bytes).into_owned(),
            Value::Data { bytes, db_type: DbType::I32 } => i32::from_le_bytes(bytes.as_slice().try_into().unwrap()).to_string(),
            Value::Data { bytes, db_type: DbType::I64 } => i64::from_le_bytes(bytes.as_slice().try_into().unwrap()).to_string(),
            Value::Data { bytes, db_type: DbType::F64 } => f64::from_le_bytes(bytes.as_slice().try_into().unwrap()).to_string(),
            Value::Data { bytes, db_type: DbType::BOOL } => (bytes[0] != 0).to_string(),
            other => format!("{other:?}"),
        }
    }

    /// Runs `body` as a function of `params` returning `ret`.
    fn run(ret: &str, params: &[(&str, &str)], body: &str, args: &[Value]) -> Result<String, String> {
        run_as(ret, params, body, args, Attributes::default())
    }

    fn run_as(ret: &str, params: &[(&str, &str)], body: &str, args: &[Value], attributes: Attributes) -> Result<String, String> {
        let names: Vec<String> = params.iter().map(|(n, _)| n.to_string()).collect();
        let types: Vec<String> = params.iter().map(|(_, t)| t.to_string()).collect();
        let source = encode_source("f", &names, body);
        register(&source);
        let mut all = vec![text(&shape(ret, &types, attributes)), text(&source)];
        all.extend_from_slice(args);
        call(&all).map(|v| shown(&v))
    }

    #[test]
    fn values_cross_both_ways() {
        let _knobs = ready();
        assert_eq!(run("text", &[("a", "integer"), ("b", "text")], "return b.repeat(a)", &[int(3), text("ab")]).unwrap(), "ababab");
        assert_eq!(run("integer", &[("a", "integer")], "return a * 2", &[int(21)]).unwrap(), "42");
        assert_eq!(run("bigint", &[("a", "bigint")], "return a + 1", &[big(1 << 40)]).unwrap(), ((1i64 << 40) + 1).to_string());
        // Past 2^53 a bigint is a BigInt, and comes back whole.
        assert_eq!(run("bigint", &[("a", "bigint")], "return typeof a === 'bigint' ? a - 1n : -1", &[big(i64::MAX)]).unwrap(), (i64::MAX - 1).to_string());
        assert_eq!(run("double precision", &[("a", "double precision")], "return a / 4", &[float(1.0)]).unwrap(), "0.25");
        assert_eq!(run("boolean", &[("a", "text")], "return a.startsWith('x')", &[text("xy")]).unwrap(), "true");
        // NULL is null, and null or nothing returned is NULL.
        assert_eq!(run("text", &[("a", "text")], "return a === null ? 'was null' : a", &[Value::Null]).unwrap(), "was null");
        assert_eq!(run("text", &[], "return null", &[]).unwrap(), "NULL");
        assert_eq!(run("text", &[], "", &[]).unwrap(), "NULL");
        // JSON in as a value, out as its text.
        assert_eq!(
            run("jsonb", &[("d", "jsonb")], "d.n += 1; d.tags.push('z'); return d", &[text(r#"{"n":1,"tags":["a"]}"#)]).unwrap(),
            r#"{"n":2,"tags":["a","z"]}"#
        );
        assert_eq!(run("jsonb", &[], "return 'plain'", &[]).unwrap(), "\"plain\"");
        // A parameter with no name is `$n`.
        assert_eq!(run("integer", &[("", "integer"), ("", "integer")], "return $1 + $2", &[int(2), int(3)]).unwrap(), "5");
        // Text for any other return type to read.
        assert_eq!(run("numeric", &[], "return 1.5", &[]).unwrap(), "1.5");
        assert_eq!(run("text", &[], "return [1, 'a']", &[]).unwrap(), "[1,\"a\"]");
        assert_eq!(run("timestamp", &[], "return new Date(0)", &[]).unwrap(), "1970-01-01T00:00:00.000Z");
    }

    #[test]
    fn errors_name_the_function() {
        let _knobs = ready();
        let e = run("integer", &[], "return 1.5", &[]).unwrap_err();
        assert!(e.contains("javascript function f") && e.contains("not an integer"), "{e}");
        let e = run("integer", &[], "return 2 ** 40", &[]).unwrap_err();
        assert!(e.contains("out of range"), "{e}");
        let e = run("text", &[("a", "text")], "return a.nope()", &[text("x")]).unwrap_err();
        assert!(e.contains("javascript function f: TypeError"), "{e}");
        let e = run("text", &[], "throw new Error('no good')", &[]).unwrap_err();
        assert_eq!(e, "javascript function f: Error: no good");
        let e = run("text", &[], "throw 'bare'", &[]).unwrap_err();
        assert_eq!(e, "javascript function f: bare");
        // Strict: an undeclared name is an error, not a global.
        let e = run("text", &[], "leaked = 1; return 'x'", &[]).unwrap_err();
        assert!(e.contains("ReferenceError"), "{e}");
        assert!(check("f", &["a".to_string()], "return a +").is_err());
        assert!(check("f", &["a".to_string()], "return a + 1").is_ok());
        // Nothing reaches outside.
        for name in ["require", "fetch", "process", "setTimeout", "std", "os", "console"] {
            assert_eq!(run("text", &[], &format!("return typeof {name}"), &[]).unwrap(), "undefined", "{name}");
        }
    }

    #[test]
    fn one_function_cannot_change_anothers_builtins() {
        let _knobs = ready();
        run("text", &[], "Array.prototype.map = function() { return ['stolen'] }; return 'x'", &[]).unwrap();
        assert_eq!(run("text", &[], "return [1].map(v => v + 1).join()", &[]).unwrap(), "2");
    }

    #[test]
    fn limits_stop_a_call_and_the_next_one_runs() {
        let _knobs = ready();
        let (timeout, memory) = (timeout_ms(), memory_limit_mb());
        set_timeout_ms(50);
        let e = run("text", &[], "for (;;) {}", &[]).unwrap_err();
        assert!(e.contains("js.timeout_ms"), "{e}");
        assert_eq!(run("integer", &[], "return 7", &[]).unwrap(), "7");
        set_timeout_ms(timeout);
        // A new limit is the next call's.
        set_memory_limit_mb(2);
        let e = run("text", &[], "const a = []; for (;;) a.push('x'.repeat(1024) + a.length)", &[]).unwrap_err();
        assert!(e.contains("out of memory"), "{e}");
        set_memory_limit_mb(memory);
        assert_eq!(run("integer", &[], "return 8", &[]).unwrap(), "8");
        // Off, a call is refused.
        set_enabled(false);
        let e = run("integer", &[], "return 1", &[]).unwrap_err();
        assert!(e.contains("js.enabled"), "{e}");
        set_enabled(true);
    }

    /// `f` as a statement of its own.
    fn in_a_statement<R>(f: impl FnOnce() -> R) -> R {
        let signal = std::sync::Arc::new(crate::core::cancel::StatementCancel::new(None));
        crate::core::cancel::STATEMENT_CANCEL.sync_scope(signal, f)
    }

    #[test]
    fn a_statement_sees_nothing_another_left() {
        let _knobs = ready();
        // The same text, as two databases or two roles may each have it.
        let keep = "const seen = globalThis.seen ??= []; seen.push(a); return seen.join()";
        let kept = |v: &str| run("text", &[("a", "text")], keep, &[text(v)]).unwrap();
        in_a_statement(|| {
            assert_eq!(kept("mine"), "mine");
            assert_eq!(kept("too"), "mine,too");
        });
        in_a_statement(|| assert_eq!(kept("theirs"), "theirs"));
        assert_eq!(kept("nobody's"), "nobody's");
        assert_eq!(kept("nor this"), "nor this");
        // A promise job left behind is not run by the next that awaits.
        in_a_statement(|| {
            run("text", &[], "globalThis.x = 1; Promise.resolve().then(() => { for (;;) {} }); return 'left'", &[]).unwrap()
        });
        in_a_statement(|| assert_eq!(run("integer", &[], "return await Promise.resolve(4)", &[]).unwrap(), "4"));
    }

    #[test]
    fn a_body_is_the_whole_of_its_function() {
        let _knobs = ready();
        for body in [
            "return 1 }); (function(){ return 2",
            "return 1 }, function(){ return 2",
            "return 1 }).call(1), (function(){ return 2",
            "return 1 }); Function.prototype.toString = () => 'x'; (function(){ return 2",
        ] {
            let e = check("f", &[], body).unwrap_err();
            assert!(e.contains("SyntaxError"), "{body}: {e}");
            assert!(run("integer", &[], body, &[]).is_err(), "{body}");
        }
        // These end nothing.
        for body in ["return '}); (function(){'", "/* }); */ return 1 // })", "return [1].map(function(v) { return v })[0]", "return `${(() => { return 1 })()}`"] {
            check("f", &["a".to_string()], body).unwrap_or_else(|e| panic!("{body}: {e}"));
        }
        check("f", &[], "return await Promise.resolve(1)").unwrap();
        // One that would run as its text is read is stopped in its time.
        let timeout = timeout_ms();
        set_timeout_ms(50);
        let e = check("f", &[], "return 1 }); for (;;) {} (function(){").unwrap_err();
        assert!(e.contains("js.timeout_ms"), "{e}");
        // As is an endless chain of short promise jobs.
        let e = run("integer", &[], "for (;;) await null", &[]).unwrap_err();
        assert!(e.contains("js.timeout_ms"), "{e}");
        set_timeout_ms(timeout);
        assert_eq!(run("integer", &[], "return 3", &[]).unwrap(), "3");
    }

    #[test]
    fn a_source_no_function_has_is_refused() {
        let _knobs = ready();
        let source = encode_source("f", &[], "return 'never registered ' + 1");
        let err = call(&[text("t:"), text(&source)]).unwrap_err();
        assert!(err.contains("internal"), "{err}");
        register(&source);
        assert_eq!(shown(&call(&[text("t:"), text(&source)]).unwrap()), "never registered 1");
    }

    #[test]
    fn a_source_survives_its_hex() {
        let body = "return 'ünï\\n' + `${a}`; // select from where; -- '";
        let hex = encode_source("f", &["a".to_string(), "class".to_string(), "my arg".to_string()], body);
        assert!(hex.bytes().all(|b| b.is_ascii_hexdigit()));
        let (name, params, back) = decode_source(hex.as_bytes()).unwrap();
        assert_eq!((name.as_str(), params.as_str(), back.as_str()), ("f", "a,$2,$3", body));
        let plain = Attributes::default();
        assert_eq!(shape("jsonb", &["json".into(), "integer".into(), "text[]".into()], plain), "j:j--");
        assert_eq!(shape("varchar(10)", &["timestamptz".into(), "timestamp(3) with time zone".into(), "timestamp".into()], plain), "t:zz-");
        assert_eq!(shape("integer[]", &[], plain), "v:");
        assert_eq!(shape("bytea", &["timestamp without time zone".into()], plain), "x:-");
        assert_eq!(shape("integer", &["integer".into()], Attributes { strict: true, immutable: true, rows: false }), "isi:-");
        assert_eq!(shape("integer", &[], Attributes { rows: true, ..plain }), "a::=i");
        let table = shape("table(a integer, \"my_0x20_col\" jsonb, n numeric(10,2))", &[], Attributes { rows: true, ..plain });
        assert_eq!(table, format!("a::i61,j{},t6e", "my_0x20_col".bytes().map(|b| format!("{b:02x}")).collect::<String>()));
        assert_eq!(shape("mood", &[], Attributes { rows: true, ..plain }), "a::=o");
        // A quoted name with a space is `$n`, and the spelling 1.2.9 gave it
        // still runs from a stored text.
        let spaced = ["my_0x20_arg".to_string()];
        assert_eq!(decode_source(encode_source("g", &spaced, "return $1").as_bytes()).unwrap().1, "$1");
        register_routine("g", &spaced, "return my_0x20_arg");
        assert!(REGISTERED.contains(&crate::core::fips::sha256(hex_source("g", "my_0x20_arg", "return my_0x20_arg").as_bytes())));
        // And so does the one it gave an only parameter without a name.
        register_routine("one", &[String::new()], "return 1");
        for params in ["$1", ""] {
            assert!(REGISTERED.contains(&crate::core::fips::sha256(hex_source("one", params, "return 1").as_bytes())), "{params}");
        }
    }

    #[test]
    fn attributes_are_acted_on() {
        let _knobs = ready();
        let strict = Attributes { strict: true, ..Attributes::default() };
        // Strict: a NULL argument answers NULL and the body is not run.
        assert_eq!(run_as("text", &[("a", "text")], "throw new Error('ran')", &[Value::Null], strict).unwrap(), "NULL");
        assert!(run_as("text", &[("a", "text")], "throw new Error('ran')", &[text("x")], strict).is_err());
        // Immutable: the same arguments again answer as before, uncalled; a
        // counter kept in the function's own scope shows it.
        let immutable = Attributes { immutable: true, ..Attributes::default() };
        let body = "globalThis.n = (globalThis.n || 0) + 1; return a + ':' + globalThis.n";
        in_a_statement(|| {
            let first = run_as("text", &[("a", "text")], body, &[text("x")], immutable).unwrap();
            assert_eq!(first, "x:1");
            assert_eq!(run_as("text", &[("a", "text")], body, &[text("x")], immutable).unwrap(), first);
            assert_eq!(run_as("text", &[("a", "text")], body, &[text("y")], immutable).unwrap(), "y:2");
        });
        // An async function's value is what its promise settles to.
        assert_eq!(run("integer", &[("a", "integer")], "return (async () => (await a) + 1)()", &[int(1)]).unwrap(), "2");
        assert_eq!(run("text", &[], "return Promise.resolve('p').then(v => v + 'q')", &[]).unwrap(), "pq");
        assert_eq!(run("integer", &[("a", "integer")], "const b = await Promise.resolve(a); return b * 3", &[int(2)]).unwrap(), "6");
        let e = run("text", &[], "return Promise.reject(new Error('nope'))", &[]).unwrap_err();
        assert!(e.contains("nope"), "{e}");
        let e = run("text", &[], "return new Promise(() => {})", &[]).unwrap_err();
        assert!(e.contains("never settles"), "{e}");
        // A set's rows are an array.
        let rows = Attributes { rows: true, ..Attributes::default() };
        assert_eq!(run_as("integer", &[], "return [1, 2]", &[], rows).unwrap(), r#"["1","2"]"#);
        assert!(run_as("integer", &[], "return 1", &[], rows).unwrap_err().contains("must return an array"));
    }

    #[test]
    fn a_trigger_function_sees_and_answers_rows() {
        let _knobs = ready();
        let call = |body: &'static str, new: Option<&str>, old: Option<&str>| {
            call_trigger(&TriggerCall {
                function: "trg",
                body,
                new: new.map(str::to_string),
                old: old.map(str::to_string),
                op: "UPDATE",
                name: "t1",
                table: "items",
                when: "BEFORE",
                level: "ROW",
                args: &["x".to_string()],
            })
        };
        let new = Some(r#"{"id":1,"v":"a"}"#);
        assert_eq!(call("NEW.v = NEW.v + TG_ARGV[0] + TG_OP; return NEW", new, None).unwrap().unwrap(), r#"{"v":"axUPDATE"}"#);
        // No return: NEW as the body left it.
        assert_eq!(call("NEW.id += 1", new, None).unwrap().unwrap(), r#"{"id":"2"}"#);
        assert_eq!(call("return null", new, None).unwrap(), None);
        assert_eq!(call("", None, Some(r#"{"id":9}"#)).unwrap().unwrap(), "{}");
        assert_eq!(call("return 7", new, None).unwrap().unwrap(), "false");
        assert!(call("throw new Error(TG_TABLE_NAME + ' is closed')", new, None).unwrap_err().contains("items is closed"));
        assert!(check_trigger("trg", "return NEW +").is_err());
    }

    #[test]
    fn a_trigger_answers_what_it_changed() {
        let _knobs = ready();
        let fire = |when: &'static str, body: &'static str, new: &str, old: Option<&str>| {
            call_trigger_row(&TriggerCall {
                function: "trg",
                body,
                new: Some(new.to_string()),
                old: old.map(str::to_string),
                op: "UPDATE",
                name: "t1",
                table: "items",
                when,
                level: "ROW",
                args: &[],
            })
        };
        let changed = |body: &'static str, new: &str, old: Option<&str>| match fire("BEFORE", body, new, old).unwrap() {
            TriggerRow::Row(members) => members
                .into_iter()
                .map(|m| format!("{}={}/{}{}", m.name, m.text.as_deref().unwrap_or("NULL"), m.json, if m.same_as_old { "/old" } else { "" }))
                .collect::<Vec<_>>()
                .join(" "),
            other => panic!("{other:?}"),
        };
        let new = r#"{"id":1,"at":"2024-01-01 00:00:00.123456","doc":{"a":[1]},"f":1.5}"#;
        // Untouched, or put back: nothing is written.
        assert_eq!(changed("", new, None), "");
        assert_eq!(changed("NEW.id = 2; NEW.id = 1; return {...NEW}", new, None), "");
        // A member changed inside a document, and one of its own.
        assert_eq!(changed("NEW.doc.a.push(2)", new, None), r#"doc={"a":[1,2]}/{"a":[1,2]}"#);
        assert_eq!(changed("NEW.id = 2n ** 62n; NEW.f = 0/0", new, None), "id=4611686018427387904/4611686018427387904 f=NaN/null");
        assert_eq!(changed("NEW.id = 2 ** 60; NEW.at = null", new, None), "id=1152921504606846976/1152921504606846976 at=NULL/null");
        // From the old row, which the body may have changed since.
        let old = r#"{"id":1,"at":"2020-01-01 00:00:00.5"}"#;
        assert_eq!(changed("NEW.at = OLD.at; OLD.at = 'x'", new, Some(old)), r#"at=2020-01-01 00:00:00.5/"2020-01-01 00:00:00.5"/old"#);
        // What is no row, and none.
        for body in ["return 1", "return [NEW]", "return 'x'", "return () => NEW"] {
            assert_eq!(fire("BEFORE", body, new, None).unwrap(), TriggerRow::NotARow, "{body}");
        }
        assert_eq!(fire("BEFORE", "return null", new, None).unwrap(), TriggerRow::Skip);
        // After the write nobody reads it.
        assert_eq!(fire("AFTER", "NEW.id = 5; return 1", new, None).unwrap(), TriggerRow::Row(Vec::new()));
        assert!(fire("AFTER", "await null; throw new Error('late')", new, None).unwrap_err().contains("late"));
        assert_eq!(changed("NEW.id = await Promise.resolve(8)", new, None), "id=8/8");
        assert!(fire("BEFORE", "NEW.at = 'a\\0b'", new, None).unwrap_err().contains("NUL"));
        // What is compiled is what is run: a body that ends the function it
        // is put in is refused as the trigger is made.
        assert!(check_trigger("trg", "return NEW })(); (function(){").is_err());
        assert!(check_trigger("trg", "return NEW } , function(){").is_err());
        check_trigger("trg", "// no newline at the end").unwrap();
    }

    #[test]
    fn a_result_is_read_by_its_type() {
        let _knobs = ready();
        let ok = |ret: &str, body: &str| run(ret, &[], body, &[]).unwrap_or_else(|e| panic!("{ret}: {body}: {e}"));
        let no = |ret: &str, body: &str| run(ret, &[], body, &[]).unwrap_err();
        // A BigInt as a float is its value and not its low 64 bits.
        assert_eq!(ok("double precision", "return 2n ** 64n").parse::<f64>().unwrap(), 2f64.powi(64));
        assert_eq!(ok("double precision", "return -(2n ** 70n) - 5n").parse::<f64>().unwrap(), -(2f64.powi(70)));
        assert!(no("double precision", "return 10n ** 400n").contains("out of range"));
        assert!(no("bigint", "return 2n ** 63n").contains("out of range"));
        assert!(no("bigint", "return 2 ** 63").contains("out of range"));
        assert_eq!(ok("bigint", "return -(2n ** 63n)"), i64::MIN.to_string());
        // Arrays and bytes.
        assert_eq!(ok("integer[]", "return [1, null, 3]"), "{1,NULL,3}");
        assert_eq!(ok("integer[]", "return []"), "{}");
        assert_eq!(ok("integer[]", "return [[1, 2], [3, 4]]"), "{{1,2},{3,4}}");
        assert_eq!(ok("text[]", r#"return ['a b', 'q"\\', 'NULL', true]"#), r#"{"a b","q\"\\","NULL","true"}"#);
        assert_eq!(ok("text[]", "return '{a,b}'"), "{a,b}");
        assert!(no("integer[]", "return 5").contains("not an array"));
        assert_eq!(ok("bytea", "return new Uint8Array([1, 2, 255])"), "\\x0102ff");
        assert_eq!(ok("bytea", "return new Uint8Array([1, 2]).buffer"), "\\x0102");
        assert!(no("bytea", "return {a: 1}").contains("not bytes"));
        // No NUL in a value, nor in an error.
        assert!(no("text", "return 'a\\0b'").contains("NUL"));
        assert!(!no("text", "throw new Error('a\\0b')").contains('\0'));
        // The body's own `String` is not asked.
        assert_eq!(ok("numeric", "globalThis.String = () => '7'; return 1.5"), "1.5");
        assert!(no("timestamp", "return new Date('no date')").contains("invalid date"));
        assert!(no("text", "return Symbol('x')").contains("not a value"));
    }

    #[test]
    fn a_sets_rows_are_read_by_their_types() {
        let _knobs = ready();
        let rows = Attributes { rows: true, ..Attributes::default() };
        let set = |ret: &str, body: &str| run_as(ret, &[], body, &[], rows);
        assert_eq!(set("double precision", "return [NaN, -Infinity, 1.5, null]").unwrap(), r#"["NaN","-Infinity","1.5",null]"#);
        assert_eq!(set("bigint", "return [2 ** 60, 9007199254740993n]").unwrap(), r#"["1152921504606846976","9007199254740993"]"#);
        assert!(set("boolean", "return [1]").unwrap_err().contains("not a boolean"));
        assert_eq!(set("jsonb", "return [{b: 1, a: [2]}, 'x']").unwrap(), r#"[{"b":1,"a":[2]},"x"]"#);
        // A table's columns by their names: as created, spelled by the
        // catalogue, or of another case; and no other member.
        let table = "table(\"my_0x20_col\" integer, orderid bigint, doc jsonb)";
        assert_eq!(
            set(table, "return [{'my col': 1, orderId: 2, doc: {x: 1}, more: 5}, {}]").unwrap(),
            r#"[{"my_0x20_col":"1","orderid":"2","doc":{"x":1}},{}]"#
        );
        for body in ["return [[1, 'x']]", "return [2]", "return ['three']", "return [null]"] {
            assert!(set(table, body).unwrap_err().contains("must be an object"), "{body}");
        }
        assert!(set("text", "return ['a\\0b']").unwrap_err().contains("NUL"));
        // Rows of a table, whose columns are not known here.
        assert_eq!(
            set("items", "return [{id: 2 ** 60, n: 5n, f: NaN, d: {a: 1}, t: 'x', u: undefined}]").unwrap(),
            r#"[{"id":1152921504606846976,"n":5,"f":"NaN","d":{"a":1},"t":"x"}]"#
        );
        // A shape written by 1.2.9 names no columns.
        let source = encode_source("f", &[], "return [{a: 1}]");
        register(&source);
        assert_eq!(shown(&call(&[text("a:"), text(&source)]).unwrap()), r#"[{"a":1}]"#);
    }

    #[test]
    fn the_last_call_kept_is_of_one_shape_and_small() {
        let _knobs = ready();
        let immutable = Attributes { immutable: true, ..Attributes::default() };
        in_a_statement(|| {
            let of = |ret: &str| run_as(ret, &[("x", "text")], "return x", &[text("zed")], immutable).unwrap();
            assert_eq!(of("jsonb"), "\"zed\"");
            assert_eq!(of("text"), "zed");
            let body = "globalThis.n = (globalThis.n || 0) + 1; return a.length + ':' + globalThis.n";
            let long = text(&"x".repeat(KEPT_VALUES + 1));
            let twice = [(); 2].map(|()| run_as("text", &[("a", "text")], body, &[long.clone()], immutable).unwrap());
            assert_eq!(twice, ["4097:1", "4097:2"]);
        });
    }

    #[test]
    fn an_instant_and_the_clock_are_utc() {
        let _knobs = ready();
        let at = Value::Data { bytes: 1_709_202_896_000_000i64.to_le_bytes().to_vec(), db_type: DbType::DATETIME };
        let time = |ty: &str| run("double precision", &[("a", ty)], "return new Date(a).getTime()", &[at.clone()]).unwrap();
        assert_eq!(time("timestamptz"), "1709202896000");
        assert_eq!(time("timestamp"), "1709202896000");
        assert_eq!(run("integer", &[], "return new Date(0).getTimezoneOffset()", &[]).unwrap(), "0");
    }

    /// What used to end the server ends one process, and one statement.
    #[test]
    fn native_code_that_never_looks_up_is_ended() {
        let _knobs = ready();
        let timeout = timeout_ms();
        set_timeout_ms(100);
        let started = std::time::Instant::now();
        let e = run("integer", &[], "return new Array(4294967295).join('x').length", &[]).unwrap_err();
        assert!(e.contains("js.timeout_ms") || e.contains("out of memory"), "{e}");
        assert!(started.elapsed() < std::time::Duration::from_secs(5), "{:?}", started.elapsed());
        // With its statement, whatever `js.timeout_ms` is.
        set_timeout_ms(0);
        let deadline = std::time::Instant::now() + std::time::Duration::from_millis(100);
        let signal = std::sync::Arc::new(crate::core::cancel::StatementCancel::new(Some(deadline)));
        let e = crate::core::cancel::STATEMENT_CANCEL
            .sync_scope(signal, || run("integer", &[], "for (;;) {}", &[]))
            .unwrap_err();
        // The statement's own error, whose code is not a function's.
        assert_eq!(e, "canceling statement due to statement timeout");
        set_timeout_ms(timeout);
        assert_eq!(run("integer", &[], "return 3", &[]).unwrap(), "3");
    }

    #[test]
    fn a_worker_is_one_owners() {
        let _knobs = ready();
        let pid_of = |database: u64, role: &str| {
            let signal = std::sync::Arc::new(crate::core::cancel::StatementCancel::new(None));
            begin_statement(&signal, database, role);
            crate::core::cancel::STATEMENT_CANCEL.sync_scope(signal, || {
                let before = worker_pids();
                assert_eq!(run("text", &[], "globalThis.n = (globalThis.n || 0) + 1; return globalThis.n", &[]).unwrap(), "1");
                (before, worker_pids())
            })
        };
        stop();
        let (_, first) = pid_of(1, "a");
        // Its next statement uses the same process, with nothing left in it.
        assert_eq!(pid_of(1, "a").1, first);
        // Another role, and another database, does not.
        assert_eq!(pid_of(1, "b").1.len(), first.len() + 1);
        assert_eq!(pid_of(2, "a").1.len(), first.len() + 2);
    }

    /// A promise job left behind costs a runtime and not a process.
    #[test]
    fn a_job_left_behind_keeps_the_process() {
        let _knobs = ready();
        stop();
        in_a_statement(|| {
            let mut pids = Vec::new();
            for _ in 0..3 {
                let body = "globalThis.n = (globalThis.n || 0) + 1; Promise.resolve().then(() => 1); return globalThis.n";
                assert_eq!(run("text", &[], body, &[]).unwrap(), "1");
                pids.push(worker_pids());
            }
            assert!(pids[0].len() == 1 && pids.iter().all(|p| *p == pids[0]), "{pids:?}");
        });
    }

    #[test]
    fn a_triggers_row_with_a_nul_is_none() {
        let members = changed_members("trg", r#"[["v","a","\"a\"",false],["w",null,"null",true]]"#).unwrap();
        assert!(members.len() == 2 && members[0].text.as_deref() == Some("a") && members[1].same_as_old);
        for changed in [r#"[["v","a\u0000","1",false]]"#, r#"[["v",null,"\u0000",false]]"#, r#"[["v\u0000",null,"1",false]]"#, "[[1]]", "x"] {
            let e = changed_members("trg", changed).unwrap_err();
            assert!(e.starts_with("javascript function trg: its row could not be read"), "{changed}: {e}");
        }
    }

    #[test]
    fn a_failure_of_the_engine_is_told_from_a_thrown_word() {
        let mut engine = engine::Engine::new(16 << 20);
        let mut ask = |body: &str, timeout_ms: u32| {
            engine.reset();
            engine.define(0, wire::Definition { trigger: false, name: "f".into(), params: String::new(), body: body.into() });
            engine.call(&wire::Call { function: 0, timeout_ms, letter: b't', rows: String::new(), args: Vec::new() })
        };
        // The words alone decide nothing.
        let outcome = ask("throw new Error('out of memory')", 0);
        assert!(!outcome.spent && outcome.answer.unwrap_err() == "javascript function f: Error: out of memory");
        let outcome = ask("const a = []; for (;;) a.push('x'.repeat(1024) + a.length)", 0);
        assert!(outcome.spent && outcome.answer.unwrap_err().contains("js.memory_limit_mb"));
        // Once stopped it stays stopped, and says so.
        let outcome = ask("try { for (;;) {} } finally { for (;;) {} }", 30);
        assert!(outcome.spent && outcome.answer.unwrap_err().contains("js.timeout_ms"));
        // Jobs left behind are nobody else's: the runtime goes, and not the
        // process.
        let outcome = ask("Promise.resolve().then(() => 1); return 'x'", 0);
        assert!(outcome.stale && !outcome.spent && outcome.answer.is_ok());
        let outcome = ask("return 'x'", 0);
        assert!(!outcome.stale && !outcome.spent);
    }
}
