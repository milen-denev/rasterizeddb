//! The JavaScript engine of a worker process: one QuickJS runtime, the
//! functions compiled in it, and how a result is read as an SQL type.
//!
//! It runs in the worker (`super::worker`) and in unit tests, never in a
//! server: every fault of the interpreter is the end of a process, and that
//! process must hold nothing. So it knows `super::wire`'s values only.

use std::cell::Cell;
use std::collections::HashMap;
use std::time::{Duration, Instant};

use rquickjs::context::intrinsic;
use rquickjs::function::{Args, This};
use rquickjs::{CaughtError, Coerced, Context, Ctx, Function, Object, Persistent, Runtime, Type, Value};

use super::wire::{Answer, Arg, Call, Definition};

/// The native stack a call may use; the worker's thread has sixteen times
/// that, as the C code below the last check needs room too.
const STACK_BYTES: usize = 1024 * 1024;

/// The deepest array PostgreSQL has.
const ARRAY_DEPTH: usize = 6;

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

/// What must be in a context before a function may use it: `rquickjs` drops
/// the failures of the intrinsics above, and a context without its regular
/// expressions crashes on the first one.
const BUILT_INS: &[&str] = &["Object", "Array", "Date", "RegExp", "JSON", "Map", "Uint8Array", "Promise"];

thread_local! {
    /// When the running call must stop (`js.timeout_ms`).
    static DEADLINE: Cell<Option<Instant>> = const { Cell::new(None) };
    /// Why the interrupt handler stopped the running call.
    static STOPPED: Cell<Option<&'static str>> = const { Cell::new(None) };
}

/// The clock of a call, or of reading a function's text, starts.
fn begin(timeout_ms: u32) {
    DEADLINE.set((timeout_ms > 0).then(|| Instant::now() + Duration::from_millis(u64::from(timeout_ms))));
    STOPPED.set(None);
}

/// And stops: whether what ran was interrupted.
fn end() -> bool {
    DEADLINE.set(None);
    STOPPED.take().is_some()
}

/// Whether what is running must stop, noting why. Once it must, it always
/// must: a `finally` or a later promise job gets no time of its own.
fn must_stop() -> bool {
    if STOPPED.get().is_some() {
        return true;
    }
    if DEADLINE.get().is_some_and(|at| Instant::now() >= at) {
        STOPPED.set(Some("ran longer than js.timeout_ms"));
        return true;
    }
    false
}

/// Why a call has no value.
enum Fault {
    /// What the body threw.
    Threw(String),
    /// What is wrong with the value it returned, as a sentence that begins
    /// with the function: `returned 1.5, which is not an integer`.
    Says(String),
    /// The runtime ran out of memory: it is not used again.
    Memory,
    /// The engine failed in some other way of its own: the same.
    Broken(String),
}

impl Fault {
    /// Decided by what was thrown and not by its words: a body can throw any
    /// words.
    fn of(ctx: &Ctx<'_>, error: rquickjs::Error) -> Fault {
        match CaughtError::from_error(ctx, error) {
            CaughtError::Exception(e) => {
                let message = e.message().unwrap_or_default();
                let kind = e
                    .as_object()
                    .get::<_, Value>("name")
                    .ok()
                    .and_then(|n| n.as_string().and_then(|s| s.to_string().ok()))
                    .unwrap_or_else(|| "Error".to_string());
                if kind == "InternalError" {
                    return if message.contains("out of memory") {
                        Fault::Memory
                    } else {
                        Fault::Broken(format!("{kind}: {message}"))
                    };
                }
                Fault::Threw(if message.is_empty() { kind } else { format!("{kind}: {message}") })
            }
            // With no memory left to make the error of, QuickJS throws a bare
            // `null`, or nothing it could name. A body's own `throw null`
            // reads the same; it costs a runtime.
            CaughtError::Value(v) if v.is_null() || v.type_of() == Type::Uninitialized => Fault::Memory,
            CaughtError::Value(v) => Fault::Threw(match v.as_string().and_then(|s| s.to_string().ok()) {
                Some(text) => text,
                None => ctx
                    .json_stringify(v)
                    .ok()
                    .flatten()
                    .and_then(|s| s.to_string().ok())
                    .unwrap_or_else(|| "a value was thrown".to_string()),
            }),
            CaughtError::Error(rquickjs::Error::Allocation) => Fault::Memory,
            CaughtError::Error(rquickjs::Error::Utf8(_)) => {
                Fault::Says("made text that is not valid Unicode (half of a surrogate pair)".to_string())
            }
            CaughtError::Error(e) => Fault::Broken(e.to_string()),
        }
    }

    /// The error a client reads, and whether the runtime can be used again.
    fn told(self, name: &str) -> (String, bool) {
        let (said, spent) = match (STOPPED.get(), self) {
            (Some(why), _) => (format!("javascript function {name} {why}"), true),
            (None, Fault::Threw(what)) => (format!("javascript function {name}: {what}"), false),
            (None, Fault::Says(what)) => (format!("javascript function {name} {what}"), false),
            (None, Fault::Memory) => (format!("javascript function {name} ran out of memory (js.memory_limit_mb)"), true),
            (None, Fault::Broken(what)) => (format!("javascript function {name}: {what}"), true),
        };
        // An error field ends at a NUL on the wire.
        (if said.contains('\0') { said.replace('\0', "\u{fffd}") } else { said }, spent)
    }
}

/// A function's answer, and what is to become of its runtime.
pub(super) struct Outcome {
    pub(super) answer: Answer,
    /// The runtime is not trusted to be whole: its process ends.
    pub(super) spent: bool,
    /// It is whole, but holds what is not the next call's: it is dropped
    /// ([`Engine::reset`]) before another.
    pub(super) stale: bool,
}

struct Compiled {
    function: Persistent<Function<'static>>,
    context: Context,
}

/// Fields drop in order: the functions and their contexts before the runtime
/// they are in.
pub(super) struct Engine {
    compiled: HashMap<u32, Compiled>,
    runtime: Option<Runtime>,
    defined: HashMap<u32, Definition>,
    limit: usize,
}

impl Engine {
    /// An engine whose runtime may hold `limit` bytes; 0 is no limit.
    pub(super) fn new(limit: usize) -> Self {
        Engine { compiled: HashMap::new(), runtime: None, defined: HashMap::new(), limit }
    }

    /// Forgets every function and the runtime with whatever they left in it.
    pub(super) fn reset(&mut self) {
        self.compiled.clear();
        self.defined.clear();
        self.runtime = None;
    }

    /// Notes a function; its first call compiles it.
    pub(super) fn define(&mut self, id: u32, definition: Definition) {
        self.compiled.remove(&id);
        self.defined.insert(id, definition);
    }

    /// A function compiles: `CREATE FUNCTION`'s check.
    pub(super) fn check(&mut self, definition: &Definition, timeout_ms: u32) -> Outcome {
        begin(timeout_ms);
        let checked = self.compile(definition).map(|_| Arg::Null).map_err(|fault| fault.told(&definition.name));
        self.ended(checked)
    }

    /// Runs one call.
    pub(super) fn call(&mut self, call: &Call) -> Outcome {
        begin(call.timeout_ms);
        let Some(definition) = self.defined.get(&call.function).cloned() else {
            end();
            return Outcome { answer: Err("a JavaScript call names no function".to_string()), spent: true, stale: false };
        };
        if !self.compiled.contains_key(&call.function) {
            match self.compile(&definition) {
                Ok(compiled) => {
                    self.compiled.insert(call.function, compiled);
                }
                Err(fault) => {
                    let told = fault.told(&definition.name);
                    return self.ended(Err(told));
                }
            }
        }
        let compiled = &self.compiled[&call.function];
        mark_stack(&compiled.context);
        let answer = compiled.context.with(|ctx| {
            run(&ctx, &compiled.function, call).map_err(|fault| fault.told(&definition.name))
        });
        self.ended(answer)
    }

    /// The clock stops, and what is left of the call decides about the
    /// runtime. One that was interrupted or ran out of memory is not trusted
    /// to be whole. One with promise jobs left is, but they are the runtime's
    /// and not the function's, and the next function that awaits would run
    /// them.
    fn ended(&mut self, answer: Result<Arg, (String, bool)>) -> Outcome {
        let stopped = end();
        let stale = self.runtime.as_ref().is_some_and(Runtime::is_job_pending);
        match answer {
            Ok(value) => Outcome { answer: Ok(value), spent: stopped, stale },
            Err((said, spent)) => Outcome { answer: Err(said), spent: spent || stopped, stale },
        }
    }

    fn runtime(&mut self) -> Result<&Runtime, Fault> {
        if self.runtime.is_none() {
            let runtime = Runtime::new().map_err(|e| Fault::Broken(format!("the JavaScript runtime could not start: {e}")))?;
            runtime.set_memory_limit(self.limit);
            runtime.set_max_stack_size(STACK_BYTES);
            // Asked every few thousand operations.
            runtime.set_interrupt_handler(Some(Box::new(must_stop)));
            self.runtime = Some(runtime);
        }
        Ok(self.runtime.as_ref().expect("made above"))
    }

    fn compile(&mut self, definition: &Definition) -> Result<Compiled, Fault> {
        let limit = self.limit;
        let runtime = self.runtime()?;
        // Without the limit while the context is made: one it stops half way
        // lacks some of the built-ins and says nothing.
        runtime.set_memory_limit(0);
        let context = Context::custom::<Intrinsics>(runtime);
        runtime.set_memory_limit(limit);
        let context = context.map_err(|_| Fault::Memory)?;
        mark_stack(&context);
        let function = context.with(|ctx| {
            for name in BUILT_INS {
                if !ctx.globals().contains_key(*name).unwrap_or(false) {
                    return Err(Fault::Memory);
                }
            }
            whole_function(&ctx, definition)
        })?;
        Ok(Compiled { function, context })
    }
}

/// Notes this place on the stack as the one `context`'s runtime measures the
/// depth of a call from. `rquickjs` does so itself only under its `parallel`
/// feature; without this a call from a shallower place than the last was
/// refused as too deep.
fn mark_stack(context: &Context) {
    // SAFETY: the context's live runtime, on the thread that owns it; the
    // call only stores the stack pointer.
    unsafe { rquickjs::qjs::JS_UpdateStackTop(context.get_runtime_ptr()) }
}

/// The function `definition` is, in `ctx`.
fn whole_function(ctx: &Ctx<'_>, definition: &Definition) -> Result<Persistent<Function<'static>>, Fault> {
    let Definition { trigger, params, body, .. } = definition;
    // Taken before the body's text is read: native, so what the text
    // does to the prototype it hangs on does not reach it.
    let text_of: Function = ctx.eval("Function.prototype.toString").map_err(|e| Fault::of(ctx, e))?;
    // The body is a function's: `return` answers. Strict, so a misspelt name
    // is an error and not a global.
    let read = |kind: &str, body: &str| -> Result<Persistent<Function<'static>>, Fault> {
        let source = format!("{kind}({params}){{\"use strict\";\n{body}\n}}");
        let f = ctx.eval::<Function, _>(format!("({source})")).map_err(|e| Fault::of(ctx, e))?;
        // A body that closes the function it is put in (`}); … (function(){`)
        // is a script, run here and not when it is called. The function
        // is then a part of the text and not all of it.
        let whole = text_of.call::<_, String>((This(f.clone()),)).is_ok_and(|text| text == source);
        if !whole {
            return Err(Fault::Threw("SyntaxError: the body ends the function it is the body of".to_string()));
        }
        Ok(Persistent::save(ctx, f))
    };
    // A body that awaits is an async function's.
    let (function, awaits) = match read("function", body) {
        Err(Fault::Threw(said)) if body.contains("await") && STOPPED.get().is_none() => {
            (read("async function", body).map_err(|_| Fault::Threw(said))?, true)
        }
        other => (other?, false),
    };
    if !trigger {
        return Ok(function);
    }
    // A trigger's body in a function of its own, so `return` with nothing and
    // no `return` are told from `return null`. It was read by itself first: it
    // is one function's body, so it cannot end this one, and no name of the
    // wrapping is seen by it.
    let answers = "r => r === undefined ? (NEW === null ? OLD : NEW) : r";
    if awaits {
        read("async function", &format!("return ({answers})(await (async function(){{\n{body}\n}})());"))
    } else {
        read("function", &format!("return ({answers})((function(){{\n{body}\n}})());"))
    }
}

fn run(ctx: &Ctx<'_>, function: &Persistent<Function<'static>>, call: &Call) -> Result<Arg, Fault> {
    let fail = |e: rquickjs::Error| Fault::of(ctx, e);
    let function = function.clone().restore(ctx).map_err(fail)?;
    let mut bound = Args::new(ctx.clone(), call.args.len());
    for arg in &call.args {
        bound.push_arg(bind(ctx, arg)?).map_err(fail)?;
    }
    let value = settled(ctx, bound.apply::<Value>(&function).map_err(fail)?)?;
    match call.letter {
        b'a' => set_rows(ctx, &value, &call.rows),
        b'r' => trigger_row(ctx, &value, call),
        // A trigger whose row nobody reads: what it returned is not looked
        // at, as PostgreSQL ignores it.
        b'n' => Ok(Arg::Null),
        letter => scalar(ctx, &value, letter),
    }
}

fn bind<'js>(ctx: &Ctx<'js>, arg: &Arg) -> Result<Value<'js>, Fault> {
    let fail = |e: rquickjs::Error| match Fault::of(ctx, e) {
        Fault::Threw(what) => Fault::Threw(format!("an argument could not be bound: {what}")),
        other => other,
    };
    Ok(match arg {
        Arg::Null => Value::new_null(ctx.clone()),
        Arg::Bool(v) => Value::new_bool(ctx.clone(), *v),
        Arg::Int(v) => match i32::try_from(*v) {
            Ok(small) => Value::new_int(ctx.clone(), small),
            Err(_) => Value::new_float(ctx.clone(), *v as f64),
        },
        Arg::BigInt(v) => Value::new_big_int(ctx.clone(), *v).map_err(fail)?,
        Arg::Float(v) => Value::new_float(ctx.clone(), *v),
        Arg::Text(text) => rquickjs::String::from_str(ctx.clone(), text).map(|s| s.into_value()).map_err(fail)?,
        Arg::Json(text) => ctx.json_parse(text.as_str()).map_err(fail)?,
    })
}

/// Runs one promise job: whether there was one.
fn run_job(ctx: &Ctx<'_>) -> Result<bool, rquickjs::Error> {
    let mut of = std::ptr::null_mut();
    // SAFETY: the runtime is this context's, alive while `ctx` is and entered
    // on this thread; `of` is written before the call returns. The exception a
    // job leaves is the runtime's, which `ctx.catch()` takes.
    match unsafe { rquickjs::qjs::JS_ExecutePendingJob(rquickjs::qjs::JS_GetRuntime(ctx.as_raw().as_ptr()), &mut of) } {
        0 => Ok(false),
        n if n > 0 => Ok(true),
        _ => Err(rquickjs::Error::Exception),
    }
}

/// An `async` function's promise as what it settles to: its jobs are run
/// until it does. Nothing outside can settle it, so one still pending when
/// none is left never will.
fn settled<'js>(ctx: &Ctx<'js>, value: Value<'js>) -> Result<Value<'js>, Fault> {
    let Some(promise) = value.as_promise() else {
        return Ok(value);
    };
    loop {
        match promise.result::<Value>() {
            Some(Ok(settled)) => return Ok(settled),
            Some(Err(e)) => return Err(Fault::of(ctx, e)),
            None => {}
        }
        // Asked between jobs too: an endless chain of short ones interrupts
        // none of them. `told` gives the reason.
        if must_stop() {
            return Err(Fault::Broken("was stopped".to_string()));
        }
        if !run_job(ctx).map_err(|e| Fault::of(ctx, e))? {
            return Err(Fault::Says("returned a promise that never settles".to_string()));
        }
    }
}

fn is_nothing(value: &Value<'_>) -> bool {
    value.is_null() || value.is_undefined()
}

/// An object that has members to read: no array and no function.
fn is_record(value: &Value<'_>) -> bool {
    value.is_object() && !value.is_array() && !value.is_function()
}

fn stringified<'js>(ctx: &Ctx<'js>, value: &Value<'js>) -> Result<Option<String>, Fault> {
    match ctx.json_stringify(value.clone()).map_err(|e| Fault::of(ctx, e))? {
        Some(s) => s.to_string().map(Some).map_err(|e| Fault::of(ctx, e)),
        None => Ok(None),
    }
}

/// A number or a BigInt as JavaScript prints it: by the engine itself, so a
/// body that replaced `String` or a `toString` does not reach it.
fn printed<'js>(ctx: &Ctx<'js>, value: &Value<'js>) -> Result<String, Fault> {
    value.get::<Coerced<String>>().map(|c| c.0).map_err(|e| Fault::of(ctx, e))
}

/// [`printed`], an integer past the digits JavaScript prints with all of its
/// own: 2 ** 60 is 1152921504606846976 and prints as 1152921504606847000.
fn digits<'js>(ctx: &Ctx<'js>, value: &Value<'js>) -> Result<String, Fault> {
    match value.as_float() {
        Some(v) if v.fract() == 0.0 && v.abs() < 9.2e18 => Ok((v as i64).to_string()),
        _ => printed(ctx, value),
    }
}

fn no_nul(text: String) -> Result<String, Fault> {
    if text.contains('\0') {
        return Err(Fault::Says("returned text with a NUL character, which a value cannot hold".to_string()));
    }
    Ok(text)
}

fn string_of<'js>(ctx: &Ctx<'js>, value: &rquickjs::String<'js>) -> Result<String, Fault> {
    no_nul(value.to_string().map_err(|e| Fault::of(ctx, e))?)
}

/// An object's text: a `Date` as its ISO text, any other as JSON. `None`
/// where JSON has nothing for it. JSON's `null` for an invalid date is
/// refused: neither the word nor a NULL is what the body meant.
fn object_text<'js>(ctx: &Ctx<'js>, value: &Value<'js>) -> Result<Option<String>, Fault> {
    Ok(match stringified(ctx, value)? {
        Some(text) if text == "null" => {
            return Err(Fault::Says("returned an object with no value (an invalid date)".to_string()));
        }
        Some(text) if text.starts_with('"') => Some(no_nul(serde_json::from_str::<String>(&text).unwrap_or(text))?),
        other => other,
    })
}

fn integer<'js>(ctx: &Ctx<'js>, value: &Value<'js>, wide: bool) -> Result<i64, Fault> {
    let out_of_range = || Fault::Threw(if wide { "bigint out of range" } else { "integer out of range" }.to_string());
    let v = if let Some(v) = value.as_int() {
        i64::from(v)
    } else if let Some(v) = value.as_float() {
        if v.fract() != 0.0 || !v.is_finite() {
            return Err(Fault::Says(format!("returned {}, which is not an integer", printed(ctx, value)?)));
        }
        if !(-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&v) {
            return Err(out_of_range());
        }
        v as i64
    } else if value.is_big_int() {
        printed(ctx, value)?.parse::<i64>().map_err(|_| out_of_range())?
    } else if let Some(text) = value.as_string() {
        let text = string_of(ctx, text)?;
        text.trim()
            .parse::<i64>()
            .map_err(|_| Fault::Says(format!("returned \"{text}\", which is not an integer")))?
    } else {
        return Err(Fault::Says(format!("returned a {}, not an integer", value.type_name())));
    };
    if !wide && i32::try_from(v).is_err() {
        return Err(out_of_range());
    }
    Ok(v)
}

fn float<'js>(ctx: &Ctx<'js>, value: &Value<'js>) -> Result<f64, Fault> {
    let out_of_range = || Fault::Threw("double precision out of range".to_string());
    if let Some(v) = value.as_number() {
        return Ok(v);
    }
    if value.is_big_int() {
        let v = printed(ctx, value)?.parse::<f64>().map_err(|_| out_of_range())?;
        return if v.is_finite() { Ok(v) } else { Err(out_of_range()) };
    }
    let Some(text) = value.as_string() else {
        return Err(Fault::Says(format!("returned a {}, not a number", value.type_name())));
    };
    let text = string_of(ctx, text)?;
    let v = text.trim().parse::<f64>().map_err(|_| Fault::Says(format!("returned \"{text}\", which is not a number")))?;
    // `Infinity` is a value; digits past the range are not one.
    if v.is_infinite() && text.bytes().any(|b| b.is_ascii_digit()) {
        return Err(out_of_range());
    }
    Ok(v)
}

/// `value` read as the type `letter` stands for (`super::shape`).
fn scalar<'js>(ctx: &Ctx<'js>, value: &Value<'js>, letter: u8) -> Result<Arg, Fault> {
    if is_nothing(value) {
        return Ok(Arg::Null);
    }
    Ok(match letter {
        b'b' => match value.as_bool() {
            Some(v) => Arg::Bool(v),
            None => return Err(Fault::Says(format!("returned a {}, not a boolean", value.type_name()))),
        },
        b'i' => Arg::Int(integer(ctx, value, false)?),
        b'l' => Arg::Int(integer(ctx, value, true)?),
        b'd' => Arg::Float(float(ctx, value)?),
        b'j' => match stringified(ctx, value)? {
            Some(text) => Arg::Json(text),
            None => Arg::Null,
        },
        b'v' => match (value.as_string(), value.as_array()) {
            (Some(text), _) => Arg::Text(string_of(ctx, text)?),
            (None, Some(_)) => {
                let mut out = String::new();
                array_literal(ctx, value, 1, &mut out)?;
                Arg::Text(out)
            }
            (None, None) => return Err(Fault::Says(format!("returned a {}, not an array", value.type_name()))),
        },
        b'x' => Arg::Text(bytes_text(ctx, value)?),
        _ => {
            if let Some(text) = value.as_string() {
                Arg::Text(string_of(ctx, text)?)
            } else if let Some(v) = value.as_bool() {
                Arg::Text(if v { "true" } else { "false" }.to_string())
            } else if value.is_object() && !value.is_function() {
                object_text(ctx, value)?.map_or(Arg::Null, Arg::Text)
            } else if value.is_number() || value.is_big_int() {
                Arg::Text(printed(ctx, value)?)
            } else {
                return Err(Fault::Says(format!("returned a {}, which is not a value", value.type_name())));
            }
        }
    })
}

/// A `bytea`'s text of a `Uint8Array`, an `ArrayBuffer` or a string that is
/// one already. Any other object is refused: its JSON would be stored as if
/// it were the bytes.
fn bytes_text<'js>(ctx: &Ctx<'js>, value: &Value<'js>) -> Result<String, Fault> {
    if let Some(text) = value.as_string() {
        return string_of(ctx, text);
    }
    let detached = || Fault::Says("returned a buffer that is detached".to_string());
    let hex = |bytes: &[u8]| {
        let mut out = String::with_capacity(2 + bytes.len() * 2);
        out.push_str("\\x");
        for b in bytes {
            out.push(char::from(b"0123456789abcdef"[usize::from(b >> 4)]));
            out.push(char::from(b"0123456789abcdef"[usize::from(b & 15)]));
        }
        out
    };
    if let Some(object) = value.as_object() {
        // SAFETY (both): no JavaScript runs while the bytes are read.
        if let Some(array) = object.as_typed_array::<u8>() {
            return unsafe { array.as_bytes() }.map(hex).ok_or_else(detached);
        }
        if let Some(buffer) = object.as_array_buffer() {
            return unsafe { buffer.as_bytes() }.map(hex).ok_or_else(detached);
        }
    }
    Err(Fault::Says(format!("returned a {}, not bytes (a Uint8Array, an ArrayBuffer or text)", value.type_name())))
}

/// An array as PostgreSQL's array literal.
fn array_literal<'js>(ctx: &Ctx<'js>, value: &Value<'js>, depth: usize, out: &mut String) -> Result<(), Fault> {
    let Some(array) = value.as_array() else { return Ok(()) };
    if depth > ARRAY_DEPTH {
        return Err(Fault::Says(format!("returned an array of more than {ARRAY_DEPTH} dimensions")));
    }
    let quoted = |text: &str, out: &mut String| {
        out.push('"');
        for c in text.chars() {
            if matches!(c, '"' | '\\') {
                out.push('\\');
            }
            out.push(c);
        }
        out.push('"');
    };
    out.push('{');
    for i in 0..array.len() {
        if i > 0 {
            out.push(',');
        }
        let element: Value = array.get(i).map_err(|e| Fault::of(ctx, e))?;
        if is_nothing(&element) {
            out.push_str("NULL");
        } else if element.is_array() {
            array_literal(ctx, &element, depth + 1, out)?;
        } else if element.is_number() || element.is_big_int() {
            out.push_str(&digits(ctx, &element)?);
        } else {
            match scalar(ctx, &element, b't')? {
                Arg::Text(text) => quoted(&text, out),
                _ => out.push_str("NULL"),
            }
        }
        // A sparse array is as long as it says.
        if must_stop() {
            return Err(Fault::Broken("was stopped".to_string()));
        }
    }
    out.push('}');
    Ok(())
}

fn json_text(text: &str) -> String {
    serde_json::to_string(text).unwrap_or_else(|_| "\"\"".to_string())
}

/// A value of a set's row as a member of the JSON its SQL reads: a document
/// as it is, anything else as text, which the cast to the column's type then
/// reads whole. As JSON numbers `NaN` was NULL and a bigint lost digits.
fn row_member(value: Arg) -> String {
    match value {
        Arg::Null => "null".to_string(),
        Arg::Bool(v) => json_text(if v { "true" } else { "false" }),
        Arg::Int(v) | Arg::BigInt(v) => json_text(&v.to_string()),
        Arg::Float(v) if v.is_nan() => json_text("NaN"),
        Arg::Float(v) if v.is_infinite() => json_text(if v > 0.0 { "Infinity" } else { "-Infinity" }),
        Arg::Float(v) => json_text(&format!("{v:?}")),
        Arg::Text(text) => json_text(&text),
        Arg::Json(text) => text,
    }
}

/// A member of a row whose columns are not known here (`SETOF <table>`):
/// kept as the JSON it is, with what JSON has no number for as text.
fn loose_member<'js>(ctx: &Ctx<'js>, value: &Value<'js>) -> Result<Option<String>, Fault> {
    if value.is_number() || value.is_big_int() {
        let text = digits(ctx, value)?;
        let plain = value.as_number().is_none_or(f64::is_finite);
        return Ok(Some(if plain { text } else { json_text(&text) }));
    }
    if let Some(text) = value.as_string() {
        return Ok(Some(json_text(&string_of(ctx, text)?)));
    }
    stringified(ctx, value)
}

/// A column of a `RETURNS TABLE (…)` row, as `super::row_columns` wrote it.
struct Column {
    letter: u8,
    /// Its name as the catalogue spells it, which the SQL looks for.
    stored: String,
    /// And as its creator wrote it.
    shown: String,
}

fn columns_of(rows: &str) -> Option<Vec<Column>> {
    rows.split(',')
        .map(|piece| {
            let (letter, name) = piece.split_at_checked(1)?;
            let stored = String::from_utf8(super::unhex(name.as_bytes())?).ok()?;
            let shown = crate::core::sql_scan::shown_spaces(&stored).into_owned();
            Some(Column { letter: letter.as_bytes()[0], stored, shown })
        })
        .collect()
}

/// `object`'s member for `column`: of its name, then of the name as the
/// catalogue spells it, then of one that differs in case only (an unquoted
/// SQL name is lowercase, whatever the body calls it).
fn member_for<'js>(ctx: &Ctx<'js>, object: &Object<'js>, column: &Column) -> Result<Value<'js>, Fault> {
    let fail = |e: rquickjs::Error| Fault::of(ctx, e);
    let exact: Value = object.get(column.shown.as_str()).map_err(fail)?;
    if !exact.is_undefined() {
        return Ok(exact);
    }
    if column.stored != column.shown {
        let stored: Value = object.get(column.stored.as_str()).map_err(fail)?;
        if !stored.is_undefined() {
            return Ok(stored);
        }
    }
    for key in object.keys::<String>() {
        let key = key.map_err(fail)?;
        if key.eq_ignore_ascii_case(&column.shown) {
            return object.get(key.as_str()).map_err(fail);
        }
    }
    Ok(exact)
}

/// A set-returning function's array as the JSON array its SQL reads, each
/// row by the declared types (`super::row_columns`). A shape without them
/// was written by an earlier release into a stored text: plain JSON.
fn set_rows<'js>(ctx: &Ctx<'js>, value: &Value<'js>, rows: &str) -> Result<Arg, Fault> {
    let Some(array) = value.as_array() else {
        return Err(Fault::Says(format!("returns a set: it must return an array, not a {}", value.type_name())));
    };
    if rows.is_empty() {
        return Ok(Arg::Json(stringified(ctx, value)?.unwrap_or_else(|| "[]".to_string())));
    }
    let one = rows.strip_prefix('=').and_then(|letter| letter.bytes().next());
    let columns = match one {
        Some(_) => Vec::new(),
        None => columns_of(rows).ok_or_else(|| Fault::Broken("a set's columns could not be read".to_string()))?,
    };
    let mut out = String::from("[");
    for i in 0..array.len() {
        if i > 0 {
            out.push(',');
        }
        let row: Value = array.get(i).map_err(|e| Fault::of(ctx, e))?;
        match one {
            Some(b'o') if is_record(&row) => {
                let object = row.as_object().expect("a record is an object");
                out.push('{');
                let mut first = true;
                for member in object.props::<String, Value>() {
                    let (name, member) = member.map_err(|e| Fault::of(ctx, e))?;
                    if is_nothing(&member) {
                        continue;
                    }
                    let Some(text) = loose_member(ctx, &member)? else { continue };
                    if !std::mem::take(&mut first) {
                        out.push(',');
                    }
                    out.push_str(&json_text(&name));
                    out.push(':');
                    out.push_str(&text);
                }
                out.push('}');
            }
            Some(letter) => out.push_str(&row_member(scalar(ctx, &row, letter)?)),
            None => {
                let Some(object) = row.as_object().filter(|_| is_record(&row)) else {
                    return Err(Fault::Says(format!(
                        "returns a table: a row must be an object with its columns, not a {}",
                        row.type_name()
                    )));
                };
                out.push('{');
                let mut first = true;
                for column in &columns {
                    // Left out, a column is NULL. Written as JSON's `null` a
                    // document column held that and was not NULL.
                    let member = scalar(ctx, &member_for(ctx, object, column)?, column.letter)?;
                    if member == Arg::Null {
                        continue;
                    }
                    if !std::mem::take(&mut first) {
                        out.push(',');
                    }
                    out.push_str(&json_text(&column.stored));
                    out.push(':');
                    out.push_str(&row_member(member));
                }
                out.push('}');
            }
        }
        // The loop is this code's and not the interpreter's, which asks by
        // itself only while it runs something.
        if must_stop() {
            return Err(Fault::Broken("was stopped".to_string()));
        }
    }
    out.push(']');
    Ok(Arg::Json(out))
}

/// A member of a trigger's row: its text, and as JSON. `None` for what JSON
/// leaves out of an object (`undefined`, a function).
type Member = (Option<String>, String);

fn member<'js>(ctx: &Ctx<'js>, value: &Value<'js>) -> Result<Option<Member>, Fault> {
    if value.is_null() {
        return Ok(Some((None, "null".to_string())));
    }
    if value.is_undefined() || value.is_function() || value.is_symbol() {
        return Ok(None);
    }
    if let Some(v) = value.as_bool() {
        let text = if v { "true" } else { "false" }.to_string();
        return Ok(Some((Some(text.clone()), text)));
    }
    if value.is_number() || value.is_big_int() {
        let text = digits(ctx, value)?;
        let json = if value.as_number().is_none_or(f64::is_finite) { text.clone() } else { "null".to_string() };
        return Ok(Some((Some(text), json)));
    }
    if let Some(text) = value.as_string() {
        let text = string_of(ctx, text)?;
        let json = json_text(&text);
        return Ok(Some((Some(text), json)));
    }
    let Some(json) = stringified(ctx, value)? else { return Ok(None) };
    let text = if json == "null" {
        None
    } else if json.starts_with('"') {
        Some(no_nul(serde_json::from_str::<String>(&json).unwrap_or_else(|_| json.clone()))?)
    } else {
        Some(json.clone())
    };
    Ok(Some((text, json)))
}

/// What a `BEFORE … FOR EACH ROW` trigger returned: NULL to skip the row,
/// `false` for what is no row, otherwise the members that are not what was
/// handed in, as `[[name, text, json, is it OLD's], …]`.
///
/// Only those: a column's value goes in as JavaScript's nearest, so writing
/// back one the body never touched changed it (a timestamp's places, a
/// numeric's scale). The rows are read from their text again to compare, as
/// the body may have changed both objects.
fn trigger_row<'js>(ctx: &Ctx<'js>, value: &Value<'js>, call: &Call) -> Result<Arg, Fault> {
    if value.is_null() {
        return Ok(Arg::Null);
    }
    let Some(object) = value.as_object().filter(|_| is_record(value)) else {
        return Ok(Arg::Bool(false));
    };
    let handed = |n: usize| -> Result<Option<Value<'js>>, Fault> {
        match call.args.get(n) {
            Some(arg @ Arg::Json(_)) => bind(ctx, arg).map(Some),
            _ => Ok(None),
        }
    };
    let (new, old) = (handed(0)?, handed(1)?);
    let of = |row: &Option<Value<'js>>, name: &str| -> Result<Option<Member>, Fault> {
        match row.as_ref().and_then(Value::as_object) {
            Some(row) => member(ctx, &row.get::<_, Value>(name).map_err(|e| Fault::of(ctx, e))?),
            None => Ok(None),
        }
    };
    let mut changed: Vec<(String, Option<String>, String, bool)> = Vec::new();
    for entry in object.props::<String, Value>() {
        let (name, returned) = entry.map_err(|e| Fault::of(ctx, e))?;
        let Some(returned) = member(ctx, &returned)? else { continue };
        let before = of(if new.is_some() { &new } else { &old }, &name)?;
        if before.as_ref() == Some(&returned) {
            continue;
        }
        let olds = new.is_some() && of(&old, &name)?.as_ref() == Some(&returned);
        changed.push((name, returned.0, returned.1, olds));
        if must_stop() {
            return Err(Fault::Broken("was stopped".to_string()));
        }
    }
    serde_json::to_string(&changed).map(Arg::Json).map_err(|e| Fault::Broken(e.to_string()))
}
