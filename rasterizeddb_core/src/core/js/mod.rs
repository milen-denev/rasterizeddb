//! PREVIEW: scalar functions written in JavaScript.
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
//! QuickJS-ng (the `rquickjs` crate), an interpreter: about a fifth of a
//! megabyte for a runtime and no warm-up, where a JIT engine costs megabytes
//! an isolate and pays off only on long loops. Each thread that evaluates a
//! call keeps one runtime, made on its first call ([`THREAD`]); a server
//! that calls no JavaScript function allocates nothing.
//!
//! Each function has its own context in that runtime, so one function cannot
//! change the built-ins another sees (`Array.prototype.map`, `JSON`), and
//! its compiled form is kept there: a call binds the arguments and runs it.
//! A context is found by the hex text, compared with the last one used first.
//!
//! # Limits
//!
//! - `js.memory_limit_mb`: what one thread's runtime may hold.
//! - `js.timeout_ms`: how long one call may run; the statement's own cancel
//!   signal (`statement_timeout`, a `CancelRequest`) stops it too.
//! - No file, socket, timer or module: a function computes over its
//!   arguments and nothing else. An `async` function's promise is run to
//!   its end by its own microtasks.
//!
//! A runtime that hit a limit is dropped and made again by the next call.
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
//! (`JSON.stringify`), or text that the return type then reads. `undefined`
//! and `null` are NULL.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// The internal function a call of a JavaScript function is rewritten to.
pub const CALL_FUNCTION: &str = "__rdb_js";

/// What `CREATE FUNCTION` tells its client while this is a preview.
pub const PREVIEW_NOTICE: &str =
    "JavaScript functions are a preview feature: their behaviour may change between releases";

static ENABLED: AtomicBool = AtomicBool::new(false);
static MEMORY_LIMIT_MB: AtomicU64 = AtomicU64::new(16);
static TIMEOUT_MS: AtomicU64 = AtomicU64::new(5_000);
/// Calls made and the runtimes alive, for `SHOW`.
pub static CALLS: AtomicU64 = AtomicU64::new(0);
pub static RUNTIMES: AtomicU64 = AtomicU64::new(0);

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

#[cfg(feature = "js_functions")]
fn registered(source: &[u8]) -> bool {
    REGISTERED.contains(&crate::core::fips::sha256(source))
}

/// Whether this build has the engine (feature `js_functions`).
pub const fn built() -> bool {
    cfg!(feature = "js_functions")
}

/// `js.enabled`: off (the default while this is a preview), a JavaScript
/// function can be neither created nor called.
pub fn enabled() -> bool {
    built() && ENABLED.load(Ordering::Relaxed)
}

pub fn set_enabled(on: bool) {
    ENABLED.store(on, Ordering::Relaxed);
}

/// `js.memory_limit_mb`: what one thread's runtime may hold; 0 is no limit.
pub fn memory_limit_mb() -> u64 {
    MEMORY_LIMIT_MB.load(Ordering::Relaxed)
}

/// Runtimes already made keep the limit they were made with until they are
/// made again.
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
    None
}

/// How a result of SQL type `return_type` (as `functions::type_text` keeps
/// it) is read, then how each argument of `arg_types` is bound: the first
/// argument of [`CALL_FUNCTION`].
///
/// `<result><flags>:<arguments>`. Result: `b` boolean, `i` integer of 32
/// bits or fewer, `l` bigint, `d` a float, `j` JSON, `a` an array as JSON (a
/// set-returning function's rows), `t` text for the return type to read.
/// Flags: `s` strict (a NULL argument answers NULL, uncalled), `i` immutable
/// (a call with the arguments of the one before it answers as it did).
/// Argument: `j` parsed as JSON, `-` by the value's own type.
pub fn shape(return_type: &str, arg_types: &[String], attributes: Attributes) -> String {
    let base = |t: &str| {
        let t = t.trim();
        t.split(['(', '[']).next().unwrap_or(t).trim().to_string()
    };
    let is_array = |t: &str| t.contains('[');
    let mut out = String::with_capacity(4 + arg_types.len());
    out.push(if attributes.rows {
        'a'
    } else if is_array(return_type) {
        't'
    } else {
        match base(return_type).as_str() {
            "boolean" | "bool" => 'b',
            "smallint" | "int2" | "integer" | "int" | "int4" => 'i',
            "bigint" | "int8" => 'l',
            "real" | "float4" | "double precision" | "float8" | "float" => 'd',
            "json" | "jsonb" => 'j',
            _ => 't',
        }
    });
    if attributes.strict {
        out.push('s');
    }
    if attributes.immutable {
        out.push('i');
    }
    out.push(':');
    for t in arg_types {
        out.push(if !is_array(t) && matches!(base(t).as_str(), "json" | "jsonb") { 'j' } else { '-' });
    }
    out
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

/// Runs a trigger function: `Ok(None)` when it returned `null` (the row is
/// skipped), otherwise the row it returned as a JSON object. A body that
/// returns nothing answers `NEW` as the body left it (`OLD` for a delete).
pub fn call_trigger(call: &TriggerCall<'_>) -> Result<Option<String>, String> {
    use crate::core::db_type::DbType;
    use crate::core::rql::expr::Value;
    let text = |s: &str| Value::Data { bytes: s.as_bytes().to_vec(), db_type: DbType::STRING };
    let document = |d: &Option<String>| d.as_deref().map_or(Value::Null, text);
    // The body in a function of its own, so `return` with nothing and no
    // `return` are told from `return null`.
    let body = format!(
        "const __row = (function(){{\n{}\n}})();\nreturn __row === undefined ? (NEW === null ? OLD : NEW) : __row;",
        call.body
    );
    let names: Vec<String> = TRIGGER_PARAMETERS.iter().map(|p| p.to_string()).collect();
    let argv = serde_json::to_string(call.args).unwrap_or_else(|_| "[]".to_string());
    let args = [
        text("j:jj-----j"),
        text(&encode_source(call.function, &names, &body)),
        document(&call.new),
        document(&call.old),
        text(call.op),
        text(call.name),
        text(call.table),
        text(call.when),
        text(call.level),
        text(&argv),
    ];
    match call_as(&args, true)? {
        Value::Null => Ok(None),
        Value::Data { bytes, .. } => String::from_utf8(bytes).map(Some).map_err(|e| e.to_string()),
    }
}

/// [`check`] for a trigger function's body.
pub fn check_trigger(name: &str, body: &str) -> Result<(), String> {
    let names: Vec<String> = TRIGGER_PARAMETERS.iter().map(|p| p.to_string()).collect();
    check(name, &names, body)
}

/// The function as the second argument of [`CALL_FUNCTION`] carries it: hex
/// of its name, its parameters (comma-separated; `$n` for one with no name,
/// which is an identifier in JavaScript) and its body, a line each.
pub fn encode_source(name: &str, arg_names: &[String], body: &str) -> String {
    let text = format!("{}\n{}\n{}", name.replace('\n', " "), parameter_list(arg_names), body);
    let mut out = String::with_capacity(text.len() * 2);
    for b in text.bytes() {
        out.push(char::from(b"0123456789abcdef"[(b >> 4) as usize]));
        out.push(char::from(b"0123456789abcdef"[(b & 15) as usize]));
    }
    out
}

fn parameter_list(arg_names: &[String]) -> String {
    arg_names
        .iter()
        .enumerate()
        .map(|(i, n)| if is_js_identifier(n) { n.clone() } else { format!("${}", i + 1) })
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
    if hex.len() % 2 != 0 {
        return Err(bad());
    }
    let digit = |b: u8| match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        _ => None,
    };
    let mut bytes = Vec::with_capacity(hex.len() / 2);
    for pair in hex.chunks_exact(2) {
        bytes.push(digit(pair[0]).ok_or_else(bad)? << 4 | digit(pair[1]).ok_or_else(bad)?);
    }
    let text = String::from_utf8(bytes).map_err(|_| bad())?;
    let mut parts = text.splitn(3, '\n');
    match (parts.next(), parts.next(), parts.next()) {
        (Some(name), Some(params), Some(body)) => Ok((name.to_string(), params.to_string(), body.to_string())),
        _ => Err(bad()),
    }
}

/// `body` as a function of `arg_names` compiles: `CREATE FUNCTION`'s check,
/// so a syntax error is the creator's and not each caller's.
pub fn check(name: &str, arg_names: &[String], body: &str) -> Result<(), String> {
    #[cfg(feature = "js_functions")]
    {
        engine::check(name, &parameter_list(arg_names), body)
    }
    #[cfg(not(feature = "js_functions"))]
    {
        let _ = (name, arg_names, body);
        Err("JavaScript functions are not built into this server (feature js_functions)".to_string())
    }
}

/// [`CALL_FUNCTION`] over its evaluated arguments: the shape, the source,
/// then the function's own arguments. The source must be a catalogue
/// function's ([`register`]).
pub fn call(args: &[crate::core::rql::expr::Value]) -> Result<crate::core::rql::expr::Value, String> {
    call_as(args, false)
}

/// [`call`]; `trusted` when the engine wrote the source itself (a trigger),
/// which is then not looked up among the registered ones.
fn call_as(args: &[crate::core::rql::expr::Value], trusted: bool) -> Result<crate::core::rql::expr::Value, String> {
    use crate::core::rql::expr::Value;
    if let Some((_, message)) = refusal() {
        return Err(message);
    }
    let (Some(Value::Data { bytes: shape, .. }), Some(Value::Data { bytes: source, .. })) = (args.first(), args.get(1)) else {
        return Err("a JavaScript call's source could not be read".to_string());
    };
    let args = &args[2..];
    let colon = shape.iter().position(|b| *b == b':').unwrap_or(shape.len());
    let flags = shape.get(1..colon).unwrap_or_default();
    if flags.contains(&b's') && args.iter().any(Value::is_null) {
        return Ok(Value::Null);
    }
    #[cfg(feature = "js_functions")]
    {
        CALLS.fetch_add(1, Ordering::Relaxed);
        let how = engine::How {
            result: shape.first().copied().unwrap_or(b't'),
            arguments: shape.get(colon + 1..).unwrap_or_default(),
            immutable: flags.contains(&b'i'),
        };
        engine::call(how, source, args, trusted)
    }
    #[cfg(not(feature = "js_functions"))]
    {
        let _ = (shape, source, args, flags, trusted);
        Err("JavaScript functions are not built into this server (feature js_functions)".to_string())
    }
}

#[cfg(feature = "js_functions")]
mod engine {
    use std::cell::{Cell, RefCell};
    use std::collections::HashMap;
    use std::sync::atomic::Ordering;
    use std::time::{Duration, Instant};

    use rquickjs::context::intrinsic;
    use rquickjs::function::Args;
    use rquickjs::{CaughtError, Context, Ctx, Function, Persistent, Runtime};

    use crate::core::db_type::DbType;
    use crate::core::rql::expr::Value;

    /// Functions one thread keeps compiled. Past it every one is dropped
    /// and compiled again as it is called: a bound, not a tuned cache.
    const KEPT_FUNCTIONS: usize = 128;

    /// The native stack a call may use, of the 32 MB a worker has.
    const STACK_BYTES: usize = 1024 * 1024;

    /// The largest integer a JavaScript number holds exactly.
    const MAX_SAFE: i64 = (1 << 53) - 1;

    /// What a function's context is made with: the language's own objects
    /// and nothing that reaches outside. `Promise` is there for `async`
    /// functions; with no timer and no I/O one settles from its own
    /// microtasks or never.
    type Intrinsics = (
        intrinsic::Date,
        intrinsic::Eval,
        intrinsic::RegExpCompiler,
        intrinsic::RegExp,
        intrinsic::Json,
        intrinsic::MapSet,
        intrinsic::TypedArrays,
        intrinsic::Promise,
    );

    /// A call's shape, read (`super::shape`).
    pub(super) struct How<'a> {
        pub(super) result: u8,
        pub(super) arguments: &'a [u8],
        pub(super) immutable: bool,
    }

    struct Compiled {
        name: String,
        function: Persistent<Function<'static>>,
        /// An immutable function's last call: its arguments and its answer.
        last_call: Option<(Vec<Value>, Value)>,
        context: Context,
    }

    /// One thread's runtime and the functions compiled in it. Fields drop in
    /// order: the functions and their contexts before the runtime.
    struct Thread {
        /// By the hex source, as the call carries it.
        functions: HashMap<Box<[u8]>, Compiled>,
        /// The key of the function called last: most calls are of it.
        last: Option<Box<[u8]>>,
        /// The statement the functions were compiled for. What a function
        /// leaves in its globals is seen by the later calls of its statement
        /// and by no other: two databases, or two roles, may hold a function
        /// of the same text, and a thread serves them all.
        statement: Option<u64>,
        runtime: Runtime,
    }

    impl Drop for Thread {
        fn drop(&mut self) {
            self.functions.clear();
            super::RUNTIMES.fetch_sub(1, Ordering::Relaxed);
        }
    }

    thread_local! {
        static THREAD: RefCell<Option<Thread>> = const { RefCell::new(None) };
        /// When the running call must stop (`js.timeout_ms`).
        static DEADLINE: Cell<Option<Instant>> = const { Cell::new(None) };
        /// Why the interrupt handler stopped the running call.
        static STOPPED: Cell<Option<&'static str>> = const { Cell::new(None) };
    }

    fn new_thread() -> Result<Thread, String> {
        let runtime = new_runtime(super::memory_limit_mb())?;
        super::RUNTIMES.fetch_add(1, Ordering::Relaxed);
        Ok(Thread { functions: HashMap::new(), last: None, statement: None, runtime })
    }

    /// The clock of a call, or of reading a function's text, starts.
    fn begin() {
        let limit = super::timeout_ms();
        DEADLINE.set((limit > 0).then(|| Instant::now() + Duration::from_millis(limit)));
        STOPPED.set(None);
    }

    /// And stops: whether what ran was interrupted.
    fn end() -> bool {
        DEADLINE.set(None);
        STOPPED.take().is_some()
    }

    /// Whether what is running must stop, noting why.
    fn must_stop() -> bool {
        if DEADLINE.get().is_some_and(|at| Instant::now() >= at) {
            STOPPED.set(Some("ran longer than js.timeout_ms"));
            return true;
        }
        if crate::core::cancel::tripped_anywhere().is_some() {
            STOPPED.set(Some("was stopped with its statement"));
            return true;
        }
        false
    }

    /// A runtime that may hold `limit` megabytes (0 is no limit), and stops
    /// what it runs when told to.
    fn new_runtime(limit: u64) -> Result<Runtime, String> {
        let runtime = Runtime::new().map_err(|e| format!("the JavaScript runtime could not start: {e}"))?;
        if limit > 0 {
            runtime.set_memory_limit((limit as usize).saturating_mul(1024 * 1024));
        }
        runtime.set_max_stack_size(STACK_BYTES);
        // Asked every few thousand operations: the call's own deadline, then
        // the statement's cancel signal.
        runtime.set_interrupt_handler(Some(Box::new(must_stop)));
        Ok(runtime)
    }

    /// What a thrown value says, as `TypeError: x is not a function`.
    fn thrown(ctx: &Ctx<'_>, error: rquickjs::Error) -> String {
        match CaughtError::from_error(ctx, error) {
            CaughtError::Exception(e) => {
                let message = e.message().unwrap_or_default();
                let kind = e
                    .as_object()
                    .get::<_, rquickjs::Value>("name")
                    .ok()
                    .and_then(|n| n.as_string().and_then(|s| s.to_string().ok()))
                    .unwrap_or_else(|| "Error".to_string());
                if message.is_empty() { kind } else { format!("{kind}: {message}") }
            }
            CaughtError::Value(v) => match v.as_string().and_then(|s| s.to_string().ok()) {
                Some(text) => text,
                None => ctx
                    .json_stringify(v)
                    .ok()
                    .flatten()
                    .and_then(|s| s.to_string().ok())
                    .unwrap_or_else(|| "a value was thrown".to_string()),
            },
            CaughtError::Error(e) => e.to_string(),
        }
    }

    /// Marks where the native stack is now as the point QuickJS measures a
    /// call's depth from.
    ///
    /// QuickJS takes that mark once, where the runtime is made, and refuses
    /// a call whose stack is `STACK_BYTES` past it. A thread's runtime is
    /// made by whichever statement calls JavaScript first and is used by
    /// every later one, each from its own depth: the executor's frames are
    /// large, so a call from a statement path a megabyte deeper than the
    /// first was refused as "Maximum call stack size exceeded" with no
    /// JavaScript frame on the stack at all. (`rquickjs` moves the mark
    /// itself only under its `parallel` feature.)
    fn mark_stack(context: &Context) {
        // SAFETY: the pointer is this context's live runtime, used on the
        // thread that owns it; the call only stores the stack pointer.
        unsafe { rquickjs::qjs::JS_UpdateStackTop(context.get_runtime_ptr()) }
    }

    fn compile(runtime: &Runtime, name: &str, params: &str, body: &str) -> Result<Compiled, String> {
        let context =
            Context::custom::<Intrinsics>(runtime).map_err(|e| format!("javascript function {name}: no context: {e}"))?;
        mark_stack(&context);
        let function = context.with(|ctx| {
            // Taken before the body's text is read: native, so what the text
            // does to the prototype it hangs on does not reach it.
            let text_of: Function = ctx
                .eval("Function.prototype.toString")
                .map_err(|e| format!("javascript function {name}: {}", thrown(&ctx, e)))?;
            // The body is a function's: `return` answers. Strict, so a
            // misspelt name is an error and not a global.
            let read = |kind: &str| -> Result<Persistent<Function<'static>>, String> {
                let source = format!("{kind}({params}){{\"use strict\";\n{body}\n}}");
                let f = ctx.eval::<Function, _>(format!("({source})")).map_err(|e| thrown(&ctx, e))?;
                // A body that closes the function it is put in (`}); … (function(){`)
                // is a script, run here and not when it is called. The function
                // is then a part of the text and not all of it.
                let whole = text_of
                    .call::<_, String>((rquickjs::function::This(f.clone()),))
                    .is_ok_and(|text| text == source);
                if !whole {
                    return Err("SyntaxError: the body ends the function it is the body of".to_string());
                }
                Ok(Persistent::save(&ctx, f))
            };
            let answer = match read("function") {
                // A body that awaits is an async function's.
                Err(said) if body.contains("await") && STOPPED.get().is_none() => read("async function").map_err(|_| said),
                other => other,
            };
            answer.map_err(|said| match STOPPED.get() {
                Some(why) => format!("javascript function {name} {why}"),
                None => format!("javascript function {name}: {said}"),
            })
        })?;
        Ok(Compiled { name: name.to_string(), function, last_call: None, context })
    }

    pub(super) fn check(name: &str, params: &str, body: &str) -> Result<(), String> {
        // Its own runtime, dropped here: a statement that only creates
        // leaves nothing behind on its thread.
        let runtime = new_runtime(8)?;
        begin();
        let checked = compile(&runtime, name, params, body).map(|_| ());
        end();
        checked
    }

    /// A NUMERIC's text is a number when a double holds every digit of it.
    fn exact_as_double(text: &str) -> bool {
        let digits = text.bytes().filter(u8::is_ascii_digit).count();
        let leading_zeros = text.bytes().filter(|b| b.is_ascii_digit() || *b == b'.').take_while(|b| *b == b'0' || *b == b'.').filter(|b| *b == b'0').count();
        digits - leading_zeros <= 15 && !text.contains(['e', 'E', 'N', 'I'])
    }

    fn bind<'js>(ctx: &Ctx<'js>, value: &Value, how: u8) -> Result<rquickjs::Value<'js>, String> {
        use crate::core::rql::pg_functions as pgf;
        let fail = |e: rquickjs::Error| format!("an argument could not be bound: {}", thrown(ctx, e));
        let string = |text: &str| rquickjs::String::from_str(ctx.clone(), text).map(|s| s.into_value()).map_err(fail);
        let Value::Data { bytes, db_type } = value else {
            return Ok(rquickjs::Value::new_null(ctx.clone()));
        };
        if how == b'j' {
            // A `json` argument may arrive as its text: the text is the
            // document, not a string to quote.
            let document = match db_type {
                DbType::STRING => String::from_utf8_lossy(bytes).into_owned(),
                _ => pgf::json_of(value)?,
            };
            return ctx.json_parse(document).map_err(fail);
        }
        Ok(match db_type {
            DbType::BOOL => rquickjs::Value::new_bool(ctx.clone(), bytes.first().is_some_and(|b| *b != 0)),
            DbType::I8 | DbType::I16 | DbType::I32 | DbType::U8 | DbType::U16 | DbType::U32 | DbType::I64 => {
                match crate::core::rql::expr::as_i64(value) {
                    Some(v) => match i32::try_from(v) {
                        Ok(small) => rquickjs::Value::new_int(ctx.clone(), small),
                        Err(_) if (-MAX_SAFE..=MAX_SAFE).contains(&v) => rquickjs::Value::new_float(ctx.clone(), v as f64),
                        Err(_) => rquickjs::Value::new_big_int(ctx.clone(), v).map_err(fail)?,
                    },
                    None => string(&pgf::text_of(value))?,
                }
            }
            DbType::F32 | DbType::F64 => match crate::core::rql::expr::as_f64(value) {
                Some(v) => rquickjs::Value::new_float(ctx.clone(), v),
                None => string(&pgf::text_of(value))?,
            },
            DbType::DECIMAL => {
                let text = pgf::text_of(value);
                match text.parse::<f64>() {
                    Ok(v) if exact_as_double(&text) => rquickjs::Value::new_number(ctx.clone(), v),
                    _ => string(&text)?,
                }
            }
            DbType::JSONB | DbType::JSONTEXT => ctx.json_parse(pgf::json_of(value)?).map_err(fail)?,
            _ => string(&pgf::text_of(value))?,
        })
    }

    fn integer(name: &str, value: &rquickjs::Value<'_>, wide: bool) -> Result<i64, String> {
        let v = if let Some(v) = value.as_int() {
            i64::from(v)
        } else if let Some(v) = value.as_float() {
            if v.fract() != 0.0 || !v.is_finite() || v.abs() >= 9.223_372_036_854_775_8e18 {
                return Err(format!("javascript function {name} returned {v}, which is not an integer"));
            }
            v as i64
        } else if let Some(big) = value.as_big_int() {
            // `JS_ToInt64Ext` wraps; a round trip tells a value past the range.
            let v = big.clone().to_i64().map_err(|_| format!("javascript function {name}: integer out of range"))?;
            let back = rquickjs::BigInt::from_i64(value.ctx().clone(), v).map(|b| b.into_value());
            if !back.is_ok_and(|b| b.strict_eq(value)) {
                return Err(format!("javascript function {name}: bigint out of range"));
            }
            v
        } else if let Some(text) = value.as_string().and_then(|s| s.to_string().ok()) {
            text.trim().parse::<i64>().map_err(|_| format!("javascript function {name} returned \"{text}\", which is not an integer"))?
        } else {
            return Err(format!("javascript function {name} returned a {}, not an integer", value.type_name()));
        };
        if !wide && i32::try_from(v).is_err() {
            return Err(format!("javascript function {name}: integer out of range"));
        }
        Ok(v)
    }

    fn result<'js>(ctx: &Ctx<'js>, name: &str, value: rquickjs::Value<'js>, how: u8) -> Result<Value, String> {
        let fail = |e: rquickjs::Error| format!("javascript function {name}: {}", thrown(ctx, e));
        // An `async` function's promise: its jobs are run until it settles.
        // Nothing outside can settle it, so one still pending then never will.
        let value = match value.as_promise() {
            Some(promise) => loop {
                match promise.result::<rquickjs::Value>() {
                    Some(Ok(settled)) => break settled,
                    Some(Err(e)) => return Err(fail(e)),
                    None => {}
                }
                // Asked between jobs too: an endless chain of short ones
                // interrupts none of them.
                if must_stop() {
                    return Err(format!("javascript function {name} {}", STOPPED.get().unwrap_or("was stopped")));
                }
                match ctx.try_execute_pending_job() {
                    Ok(true) => {}
                    Ok(false) => return Err(format!("javascript function {name} returned a promise that never settles")),
                    Err(e) => {
                        let e = match e.into_value(ctx) {
                            Ok(value) => ctx.throw(value),
                            Err(e) => e,
                        };
                        return Err(fail(e));
                    }
                }
            },
            None => value,
        };
        if value.is_null() || value.is_undefined() {
            return Ok(Value::Null);
        }
        let data = |bytes: Vec<u8>, db_type: DbType| Value::Data { bytes, db_type };
        let stringified = |value: rquickjs::Value<'js>| -> Result<Option<String>, String> {
            match ctx.json_stringify(value).map_err(fail)? {
                Some(s) => s.to_string().map(Some).map_err(fail),
                None => Ok(None),
            }
        };
        Ok(match how {
            b'b' => match value.as_bool() {
                Some(v) => data(vec![u8::from(v)], DbType::BOOL),
                None => return Err(format!("javascript function {name} returned a {}, not a boolean", value.type_name())),
            },
            b'i' => data((integer(name, &value, false)? as i32).to_le_bytes().to_vec(), DbType::I32),
            b'l' => data(integer(name, &value, true)?.to_le_bytes().to_vec(), DbType::I64),
            b'd' => {
                let v = if let Some(v) = value.as_number() {
                    v
                } else if let Some(big) = value.as_big_int() {
                    big.clone().to_i64().map_err(fail)? as f64
                } else if let Some(text) = value.as_string().and_then(|s| s.to_string().ok()) {
                    text.trim().parse::<f64>().map_err(|_| format!("javascript function {name} returned \"{text}\", which is not a number"))?
                } else {
                    return Err(format!("javascript function {name} returned a {}, not a number", value.type_name()));
                };
                data(v.to_le_bytes().to_vec(), DbType::F64)
            }
            b'a' if !value.is_array() => {
                return Err(format!(
                    "javascript function {name} returns a set: it must return an array, not a {}",
                    value.type_name()
                ));
            }
            b'j' | b'a' => match stringified(value)? {
                Some(text) => data(text.into_bytes(), DbType::STRING),
                None => Value::Null,
            },
            _ => {
                let text = if let Some(s) = value.as_string() {
                    s.to_string().map_err(fail)?
                } else if let Some(v) = value.as_bool() {
                    if v { "true" } else { "false" }.to_string()
                } else if let Some(v) = value.as_int() {
                    v.to_string()
                } else if value.is_object() && !value.is_function() {
                    // A `Date` as its ISO text, an object or array as JSON.
                    match stringified(value.clone())? {
                        Some(text) if text.starts_with('"') => serde_json::from_str::<String>(&text).unwrap_or(text),
                        Some(text) => text,
                        None => return Ok(Value::Null),
                    }
                } else {
                    // A float or a BigInt: as JavaScript prints it.
                    let global: Function = ctx.globals().get("String").map_err(fail)?;
                    global.call::<_, String>((value,)).map_err(fail)?
                };
                data(text.into_bytes(), DbType::STRING)
            }
        })
    }

    pub(super) fn call(how: How<'_>, source: &[u8], args: &[Value], trusted: bool) -> Result<Value, String> {
        THREAD.with(|slot| {
            let mut slot = slot.try_borrow_mut().map_err(|_| "a JavaScript function cannot call into SQL".to_string())?;
            if slot.is_none() {
                *slot = Some(new_thread()?);
            }
            let thread = slot.as_mut().expect("made above");
            // With no statement known, no other is known to be the same.
            let statement = crate::core::cancel::statement_id();
            if statement.is_none() || statement != thread.statement {
                if !thread.functions.is_empty() {
                    thread.functions.clear();
                    thread.last = None;
                    thread.runtime.run_gc();
                }
                thread.statement = statement;
            }
            let known = thread.last.as_deref() == Some(source) || thread.functions.contains_key(source);
            if !known {
                // Checked once, as it is compiled: a kept function passed.
                if !trusted && !super::registered(source) {
                    return Err(format!(
                        "{} is internal: call a JavaScript function by its name",
                        super::CALL_FUNCTION
                    ));
                }
                if thread.functions.len() >= KEPT_FUNCTIONS {
                    thread.functions.clear();
                    thread.runtime.run_gc();
                }
                let (name, params, body) = super::decode_source(source)?;
                begin();
                let compiled = compile(&thread.runtime, &name, &params, &body);
                if end() || compiled.as_ref().is_err_and(|e| e.contains("out of memory")) {
                    let said = compiled.err().unwrap_or_else(|| format!("javascript function {name} was stopped"));
                    *slot = None;
                    return Err(said);
                }
                thread.functions.insert(source.into(), compiled?);
            }
            if thread.last.as_deref() != Some(source) {
                thread.last = Some(source.into());
            }
            let compiled = thread.functions.get_mut(source).expect("compiled above");
            if how.immutable && compiled.last_call.as_ref().is_some_and(|(last, _)| last.as_slice() == args) {
                return Ok(compiled.last_call.as_ref().expect("checked").1.clone());
            }
            let name = compiled.name.as_str();

            begin();
            mark_stack(&compiled.context);
            let answer = compiled.context.with(|ctx| {
                let function = compiled.function.clone().restore(&ctx).map_err(|e| format!("javascript function {name}: {e}"))?;
                let mut bound = Args::new(ctx.clone(), args.len());
                for (i, arg) in args.iter().enumerate() {
                    let kind = how.arguments.get(i).copied().unwrap_or(b'-');
                    let value = bind(&ctx, arg, kind).map_err(|e| format!("javascript function {name}: {e}"))?;
                    bound.push_arg(value).map_err(|e| format!("javascript function {name}: {e}"))?;
                }
                match bound.apply::<rquickjs::Value>(&function) {
                    Ok(value) => result(&ctx, name, value, how.result),
                    Err(e) => {
                        let said = thrown(&ctx, e);
                        Err(match STOPPED.get() {
                            Some(why) => format!("javascript function {name} {why}"),
                            // Past its memory limit QuickJS throws an
                            // "out of memory" error when it can still make
                            // one and a bare `null` when it cannot: both are
                            // said as what they are, and the runtime is not
                            // kept (below). A body's own `throw null` reads
                            // the same; it costs that thread one runtime.
                            None if said == "null" || said.contains("out of memory") => {
                                format!("javascript function {name} ran out of memory (js.memory_limit_mb)")
                            }
                            None => format!("javascript function {name}: {said}"),
                        })
                    }
                }
            });
            // A runtime that ran out of memory or was interrupted is not
            // trusted to be whole: the next call makes another. Nor is one
            // with promise jobs left: they are the runtime's, and the next
            // function that awaits, whoever's it is, would run them.
            let spent = end()
                || thread.runtime.is_job_pending()
                || answer.as_ref().is_err_and(|e| e.contains("out of memory"));
            if spent {
                *slot = None;
            } else if how.immutable && let Ok(value) = &answer {
                compiled.last_call = Some((args.to_vec(), value.clone()));
            }
            answer
        })
    }
}

#[cfg(all(test, feature = "js_functions"))]
mod tests {
    use super::*;
    use crate::core::db_type::DbType;
    use crate::core::rql::expr::Value;

    /// The knobs are the process's: the tests that change them run one at a
    /// time.
    static KNOBS: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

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
        let _knobs = KNOBS.lock();
        set_enabled(true);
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
        let _knobs = KNOBS.lock();
        set_enabled(true);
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
        let _knobs = KNOBS.lock();
        set_enabled(true);
        run("text", &[], "Array.prototype.map = function() { return ['stolen'] }; return 'x'", &[]).unwrap();
        assert_eq!(run("text", &[], "return [1].map(v => v + 1).join()", &[]).unwrap(), "2");
    }

    #[test]
    fn limits_stop_a_call_and_the_next_one_runs() {
        let _knobs = KNOBS.lock();
        set_enabled(true);
        let (timeout, memory) = (timeout_ms(), memory_limit_mb());
        set_timeout_ms(50);
        let e = run("text", &[], "for (;;) {}", &[]).unwrap_err();
        assert!(e.contains("js.timeout_ms"), "{e}");
        assert_eq!(run("integer", &[], "return 7", &[]).unwrap(), "7");
        set_timeout_ms(timeout);
        // The limit is read when a runtime is made: the one above is dropped
        // by a stopped call, so this thread's next is made with 2 MB.
        set_memory_limit_mb(2);
        set_timeout_ms(20);
        let _ = run("text", &[], "for (;;) {}", &[]);
        set_timeout_ms(timeout);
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
        let _knobs = KNOBS.lock();
        set_enabled(true);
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
        let _knobs = KNOBS.lock();
        set_enabled(true);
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
        set_enabled(true);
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
        assert_eq!(shape("varchar(10)", &[], plain), "t:");
        assert_eq!(shape("integer[]", &[], plain), "t:");
        assert_eq!(shape("integer", &["integer".into()], Attributes { strict: true, immutable: true, rows: false }), "isi:-");
        assert_eq!(shape("integer", &[], Attributes { rows: true, ..plain }), "a:");
    }

    #[test]
    fn attributes_are_acted_on() {
        let _knobs = KNOBS.lock();
        set_enabled(true);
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
        assert_eq!(run_as("integer", &[], "return [1, 2]", &[], rows).unwrap(), "[1,2]");
        assert!(run_as("integer", &[], "return 1", &[], rows).unwrap_err().contains("must return an array"));
    }

    #[test]
    fn a_trigger_function_sees_and_answers_rows() {
        let _knobs = KNOBS.lock();
        set_enabled(true);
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
        assert_eq!(call("NEW.v = NEW.v + TG_ARGV[0] + TG_OP; return NEW", new, None).unwrap().unwrap(), r#"{"id":1,"v":"axUPDATE"}"#);
        // No return: NEW as the body left it.
        assert_eq!(call("NEW.id += 1", new, None).unwrap().unwrap(), r#"{"id":2,"v":"a"}"#);
        assert_eq!(call("return null", new, None).unwrap(), None);
        assert_eq!(call("", None, Some(r#"{"id":9}"#)).unwrap().unwrap(), r#"{"id":9}"#);
        assert!(call("throw new Error(TG_TABLE_NAME + ' is closed')", new, None).unwrap_err().contains("items is closed"));
        assert!(check_trigger("trg", "return NEW +").is_err());
    }
}
