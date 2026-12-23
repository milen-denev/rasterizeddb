//! The server's side of the worker processes: starting them, lending them to
//! calls, stopping them.
//!
//! - A worker belongs to one database and effective role for its life. For
//!   another it is ended and a new one started: nothing a function does to
//!   its process reaches another owner. Between two statements of its owner
//!   it only gets a new JavaScript runtime.
//! - It is lent for one call and not for a statement, so nothing that waits
//!   for a row's lock holds one, and no two statements can wait for each
//!   other over workers and locks.
//! - One thread, `rdb-js-watch`, stops calls: past their time, with their
//!   statement (its timeout, a `CancelRequest`, the client gone, the memory
//!   guard) and past the memory a worker may hold. It does so by ending the
//!   process, the one way that works on native code that never looks up. The
//!   caller only reads the pipe, which then ends.
//! - A worker that ended is the error of the one statement that used it.

use std::collections::HashMap;
use std::ffi::OsString;
use std::io::{self, BufReader, Read, Write};
use std::path::PathBuf;
use std::process::{Child, ChildStderr, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Weak};
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};

use super::Source;
use super::wire::{self, Answer, Arg, Call, Cursor, Definition};
use crate::core::cancel::{self, StatementCancel};

/// How long past `js.timeout_ms` a call is let run before its process is
/// ended: an ordinary loop is stopped by the interpreter itself in that time.
const GRACE: Duration = Duration::from_millis(250);
/// How long a worker may take to start.
const START_TIME: Duration = Duration::from_secs(10);
/// An idle worker is ended after this long.
const IDLE: Duration = Duration::from_secs(60);
/// And any after this many statements, so that one a function damaged without
/// ending it does not see its role's statements for ever.
const STATEMENTS_EACH: u32 = 1_000;
/// Functions one runtime keeps compiled; past it all are dropped.
const KEPT_FUNCTIONS: usize = 128;
/// Callers that may wait for a worker. Each holds a thread: the bound is far
/// under the 512 blocking threads the runtime has.
const WAITERS: usize = 128;
/// How often a running call is looked at.
const TICK: Duration = Duration::from_millis(10);

/// A database's id and the role's hash.
type Owner = (u64, u64);

/// The program a test names in place of the server's executable.
static PROGRAM: Mutex<Option<(PathBuf, Vec<OsString>)>> = Mutex::new(None);
/// The executable's `main` calls `run_if_asked`: it can be a worker.
static ARMED: AtomicBool = AtomicBool::new(false);

pub(super) fn arm() {
    ARMED.store(true, Ordering::Release);
}

pub(super) fn use_program(program: PathBuf, args: Vec<OsString>) {
    *PROGRAM.lock() = Some((program, args));
}

/// Whether there is a program to run a worker with. Without `run_if_asked`
/// in its `main`, starting this executable again would run the application a
/// second time.
pub(super) fn can_start() -> bool {
    ARMED.load(Ordering::Acquire) || PROGRAM.lock().is_some()
}

// --- Whose a call is ------------------------------------------------------

/// What is known of a running statement ([`begin_statement`]).
struct Statement {
    owner: Owner,
    signal: Weak<StatementCancel>,
}

/// The running statements, by their number: a scan's worker thread knows the
/// number and not the session.
static STATEMENTS: LazyLock<dashmap::DashMap<u64, Statement>> = LazyLock::new(dashmap::DashMap::new);
static ROLES: LazyLock<ahash::RandomState> = LazyLock::new(ahash::RandomState::new);

/// Takes a statement out of [`STATEMENTS`] as its signal goes.
struct Registered(u64);

impl Drop for Registered {
    fn drop(&mut self) {
        STATEMENTS.remove(&self.0);
    }
}

pub(super) fn begin_statement(signal: &Arc<StatementCancel>, database: u64, role: &str) {
    let Some(id) = cancel::STATEMENT_CANCEL.sync_scope(signal.clone(), cancel::statement_id) else { return };
    let owner = (database, ROLES.hash_one(role));
    STATEMENTS.insert(id, Statement { owner, signal: Arc::downgrade(signal) });
    signal.hold(Arc::new(Registered(id)));
}

struct Who {
    owner: Owner,
    /// Whose globals the runtime holds; `None` keeps none past the call.
    statement: Option<u64>,
    signal: Option<Arc<StatementCancel>>,
}

impl Who {
    /// The statement's own error, if it is to stop (its timeout, a cancel
    /// request, a deadlock, the memory guard): the client reads that and not
    /// that a function was running, and a driver acts on its code.
    fn stopped(&self) -> Option<String> {
        let reason = self.signal.as_ref()?.tripped()?;
        Some(reason.eval_error().as_str().to_string())
    }
}

/// Whose the call on this thread is. On a path that told nothing of itself
/// (a plan's constants folded outside a statement) it is the function's own:
/// what the runtime holds is then dropped before every call.
fn who(key: &[u8]) -> Who {
    let statement = cancel::statement_id();
    if let Some(known) = statement.and_then(|id| STATEMENTS.get(&id)) {
        return Who { owner: known.owner, statement, signal: known.signal.upgrade() };
    }
    Who { owner: (0, ROLES.hash_one(key)), statement, signal: cancel::working_for() }
}

// --- One worker -----------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq)]
enum Killed {
    No,
    Time,
    Statement,
    Memory,
}

struct Busy {
    on: bool,
    signal: Option<Arc<StatementCancel>>,
    kill_at: Option<Instant>,
    killed: Killed,
}

/// What the watch thread sees of a worker.
struct Shared {
    /// Locked to signal it, so a signal never reaches another process that
    /// got the number of one that ended.
    child: Mutex<Child>,
    pid: u32,
    /// What the process may hold; 0 is no limit.
    cap: u64,
    busy: Mutex<Busy>,
    resident: AtomicU64,
    /// The Windows job that ends it with the server.
    #[cfg(windows)]
    _job: job::Job,
}

impl Shared {
    fn begin(&self, signal: Option<Arc<StatementCancel>>, limit: Option<Duration>) {
        {
            let mut busy = self.busy.lock();
            busy.on = true;
            busy.signal = signal;
            busy.kill_at = limit.map(|l| Instant::now() + l);
        }
        // Either the watch thread sees this worker before it sleeps, or it is
        // seen to sleep here.
        std::sync::atomic::fence(Ordering::SeqCst);
        if ASLEEP.load(Ordering::SeqCst) {
            let _asleep = WATCH.lock();
            WAKE.notify_all();
        }
    }

    /// The call is over: whether the watch thread ended the process for it.
    fn end(&self) -> Killed {
        let mut busy = self.busy.lock();
        busy.on = false;
        busy.signal = None;
        busy.killed
    }

    /// Ends the process if it is still working, noting why.
    fn kill(&self, busy: &mut Busy, why: Killed) {
        busy.killed = why;
        let _ = self.child.lock().kill();
    }
}

struct Worker {
    shared: Arc<Shared>,
    to: ChildStdin,
    from: BufReader<ChildStdout>,
    errors: ChildStderr,
    owner: Owner,
    statement: Option<u64>,
    /// `js.memory_limit_mb` as it was started with.
    limit_mb: u64,
    statements: u32,
    /// The functions its runtime knows, by [`Source::key`].
    defined: HashMap<Box<[u8]>, u32>,
    /// Its runtime is to be dropped before the next call.
    reset: bool,
    /// It has answered something since it was started, and since its runtime
    /// was dropped.
    answered: bool,
    answered_since_reset: bool,
    idle_since: Instant,
    buffer: Vec<u8>,
}

impl Drop for Worker {
    fn drop(&mut self) {
        // Both ends: it leaves by itself as the pipe closes, but may be
        // running something. Waited for, so that no dead process is left.
        let mut child = self.shared.child.lock();
        let _ = child.kill();
        let _ = child.wait();
    }
}

/// What came of a call when no answer did.
enum Lost {
    /// The call was refused before it was sent; the worker is as it was.
    Refused(String),
    /// The process ended. Said without the function's name, whether that was
    /// a crash, whether the call may be made once more unseen, and whether it
    /// was ended with its statement.
    Ended { said: String, crash: bool, again: bool, stopped: bool },
}

impl Worker {
    fn start(who_owns: Owner, statement: Option<u64>, limit_mb: u64) -> Result<Worker, String> {
        let cannot = |e: io::Error| format!("its worker process could not start: {e}");
        let named = PROGRAM.lock().clone();
        let mut command = match named {
            Some((program, args)) => {
                let mut command = Command::new(program);
                command.args(args);
                command
            }
            None => {
                // The running file itself, also after an upgrade replaced it.
                #[cfg(target_os = "linux")]
                let program = PathBuf::from("/proc/self/exe");
                #[cfg(not(target_os = "linux"))]
                let program = std::env::current_exe().map_err(cannot)?;
                let mut command = Command::new(program);
                command.arg(super::WORKER_ARGUMENT);
                #[cfg(unix)]
                {
                    use std::os::unix::process::CommandExt;
                    command.arg0("rasterizeddb-js");
                }
                command
            }
        };
        // Nothing of the server's environment: a password may be in it. The
        // clock is UTC's, so a `Date` reads the same on every host.
        command.env_clear().env("RDB_JS_WORKER", "1").env("TZ", "UTC0");
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            if let Some(root) = std::env::var_os("SystemRoot") {
                command.env("SystemRoot", root);
            }
            // No console window of its own.
            command.creation_flags(0x0800_0000);
        }
        // No `pre_exec` and no directory: with either the server would fork,
        // which copies the page tables of all its memory. What else the child
        // must be it makes of itself.
        command.stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped());
        let mut child = command.spawn().map_err(cannot)?;
        let (Some(to), Some(from), Some(errors)) = (child.stdin.take(), child.stdout.take(), child.stderr.take()) else {
            let _ = child.kill();
            let _ = child.wait();
            return Err("its worker process has no pipes".to_string());
        };
        let limit = limit_mb.saturating_mul(1024 * 1024);
        // The request, the answer and their copies are beside the runtime.
        let cap = if limit == 0 { 0 } else { limit.saturating_mul(3).saturating_add(32 << 20) };
        #[cfg(windows)]
        let _job = job::Job::of(&child, cap);
        let shared = Arc::new(Shared {
            pid: child.id(),
            child: Mutex::new(child),
            cap,
            busy: Mutex::new(Busy { on: false, signal: None, kill_at: None, killed: Killed::No }),
            resident: AtomicU64::new(0),
            #[cfg(windows)]
            _job,
        });
        POOL.state.lock().all.push(shared.clone());
        watch();
        // From here an early return ends the process: `Worker` is dropped.
        let mut worker = Worker {
            shared: shared.clone(),
            to,
            from: BufReader::with_capacity(64 * 1024, from),
            errors,
            owner: who_owns,
            statement,
            limit_mb,
            statements: 1,
            defined: HashMap::new(),
            reset: false,
            answered: false,
            answered_since_reset: false,
            idle_since: Instant::now(),
            buffer: Vec::new(),
        };
        shared.begin(None, Some(START_TIME));
        let greeted = worker.greet(limit, cap);
        let killed = shared.end();
        match greeted {
            Ok(None) if killed == Killed::No => Ok(worker),
            Ok(Some(why)) => {
                POOL.forget(worker);
                Err(format!("its worker process refused to start: {why}"))
            }
            _ => {
                let said = match killed {
                    Killed::Time => "it took too long".to_string(),
                    _ => worker.last_words(killed).0,
                };
                POOL.forget(worker);
                Err(format!("its worker process did not start: {said}"))
            }
        }
    }

    /// The first exchange: why the worker will not run, if it will not.
    fn greet(&mut self, limit: u64, cap: u64) -> io::Result<Option<String>> {
        let mut hello = Vec::new();
        let framed = wire::frame(&mut hello, wire::HELLO, |out| {
            wire::put_u32(out, wire::PROTOCOL);
            wire::put_u64(out, limit);
            wire::put_u64(out, cap);
        });
        framed.map_err(io::Error::other)?;
        self.to.write_all(&hello)?;
        // A test binary prints a line of its own first.
        let mut last = [0u8; 8];
        let mut read = 0;
        while &last != wire::MAGIC {
            if read > 4096 {
                return Err(io::ErrorKind::InvalidData.into());
            }
            let mut byte = [0u8; 1];
            self.from.read_exact(&mut byte)?;
            last.rotate_left(1);
            last[7] = byte[0];
            read += 1;
        }
        wire::read_frame(&mut self.from, 64 * 1024, &mut self.buffer)?;
        let mut ready = Cursor::new(&self.buffer);
        match (ready.u8(), ready.u32(), ready.text()) {
            (Some(wire::READY), Some(wire::PROTOCOL), Some(why)) => Ok((!why.is_empty()).then_some(why)),
            (Some(wire::READY), Some(_), Some(_)) => Ok(Some("it is of another build than the server".to_string())),
            _ => Err(io::ErrorKind::InvalidData.into()),
        }
    }

    /// Sends `frames` and reads the one answer to them, which must fit
    /// `letter`; and whether the worker leaves after it.
    fn ask(&mut self, frames: &[u8], signal: Option<Arc<StatementCancel>>, letter: u8) -> Result<(Answer, bool), Lost> {
        let limit = super::timeout_ms();
        self.shared.begin(signal, (limit > 0).then(|| Duration::from_millis(limit) + GRACE));
        // As much as the value and its copies could be. Only what arrives is
        // held, whatever length is announced.
        let longest = match self.limit_mb {
            0 => u32::MAX as usize,
            mb => (mb as usize).saturating_mul(3 << 20).saturating_add(1 << 20),
        };
        let read = self
            .to
            .write_all(frames)
            .and_then(|()| wire::read_frame(&mut self.from, longest, &mut self.buffer));
        let killed = self.shared.end();
        let answer = read.ok().and_then(|()| {
            let mut from = Cursor::new(&self.buffer);
            let (Some(wire::ANSWER), Some(flags), Some(answer), true) = (from.u8(), from.u8(), from.answer(), from.is_empty())
            else {
                return None;
            };
            let holds = answer.as_ref().map_or(true, |value| wire::fits(letter, value));
            holds.then_some((answer, flags))
        });
        match answer {
            Some((answer, flags)) => {
                (self.answered, self.answered_since_reset) = (true, true);
                self.reset |= flags & wire::STALE != 0;
                Ok((answer, flags & wire::SPENT != 0 || killed != Killed::No))
            }
            None => {
                // A worker that served before may end as its old runtime is
                // dropped, which is no doing of this call: once more, on a
                // new one. A call has no effect outside its worker.
                let again = killed == Killed::No && self.answered && !self.answered_since_reset;
                let (said, crash) = self.last_words(killed);
                Err(Lost::Ended { said, crash, again, stopped: killed == Killed::Statement })
            }
        }
    }

    /// Why the process ended, as the end of a sentence that begins with the
    /// function, and whether it was a crash.
    fn last_words(&mut self, killed: Killed) -> (String, bool) {
        let (count, said) = match killed {
            Killed::Time => (&ENDED_TIME, "ran longer than js.timeout_ms"),
            Killed::Statement => (&ENDED_STATEMENT, "was stopped with its statement"),
            Killed::Memory => (&ENDED_MEMORY, "ran out of memory (js.memory_limit_mb)"),
            Killed::No => {
                // It closed its pipe or wrote nonsense: over either way. One
                // that is ending by a fault keeps that as its reason.
                let status = {
                    let mut child = self.shared.child.lock();
                    let _ = child.kill();
                    child.wait()
                };
                let mut errors = Vec::new();
                let _ = (&mut self.errors).take(4096).read_to_end(&mut errors);
                let errors = String::from_utf8_lossy(&errors);
                if errors.contains("memory allocation of") {
                    ENDED_MEMORY.fetch_add(1, Ordering::Relaxed);
                    return ("ran out of memory (js.memory_limit_mb)".to_string(), false);
                }
                ENDED_CRASH.fetch_add(1, Ordering::Relaxed);
                let how = status.map_or_else(|e| e.to_string(), how_it_ended);
                // For the server's log: the text of an assertion is there.
                if let Some(line) = errors.lines().find(|l| !l.trim().is_empty()) {
                    log::error!("a JavaScript worker process said: {}", line.trim());
                }
                return (format!("ended its worker process ({how})"), true);
            }
        };
        count.fetch_add(1, Ordering::Relaxed);
        (said.to_string(), false)
    }
}

fn how_it_ended(status: std::process::ExitStatus) -> String {
    #[cfg(unix)]
    if let Some(signal) = std::os::unix::process::ExitStatusExt::signal(&status) {
        return format!("signal {signal}");
    }
    status.code().map_or_else(|| "no exit code".to_string(), |code| format!("exit code {code}"))
}

// --- The pool -------------------------------------------------------------

#[derive(Default)]
struct State {
    idle: Vec<Worker>,
    /// Every worker there is, idle or not.
    all: Vec<Arc<Shared>>,
    /// Workers about to be in `all`.
    starting: usize,
    /// Calls being answered, by database.
    busy: HashMap<u64, usize>,
    /// Calls that wait for a worker, by database.
    waiting: HashMap<u64, usize>,
}

struct Pool {
    state: Mutex<State>,
    freed: Condvar,
}

static POOL: LazyLock<Pool> = LazyLock::new(|| Pool { state: Mutex::new(State::default()), freed: Condvar::new() });

/// A worker lent for one call. Given back when this is dropped, if it can be
/// used again.
struct Lease {
    worker: Option<Worker>,
    database: u64,
    usable: bool,
}

impl Drop for Lease {
    fn drop(&mut self) {
        let worker = self.worker.take();
        let mut over = None;
        {
            let mut state = POOL.state.lock();
            if let Some(count) = state.busy.get_mut(&self.database) {
                *count -= 1;
                if *count == 0 {
                    state.busy.remove(&self.database);
                }
            }
            if let Some(mut worker) = worker {
                let cap = worker.shared.cap;
                // The allocator may keep what a large call took: past half of
                // what it may hold it would be ended for a later call's.
                let full = cap > 0 && worker.shared.resident.load(Ordering::Relaxed) > cap / 2;
                if self.usable && !full && worker.statements < STATEMENTS_EACH && state.all.len() <= super::workers() {
                    worker.idle_since = Instant::now();
                    if worker.buffer.capacity() > 1 << 20 {
                        worker.buffer = Vec::new();
                    }
                    state.idle.push(worker);
                } else {
                    state.all.retain(|s| !Arc::ptr_eq(s, &worker.shared));
                    over = Some(worker);
                }
            }
        }
        POOL.freed.notify_one();
        // Waits for the process, and so not under the lock.
        drop(over);
    }
}

/// SQLSTATE 53000, by its first words (`pgwire::sqlstate_for`).
const NONE_FREE: &str = "insufficient resources: no JavaScript worker process became free (js.workers)";

/// Why no worker was lent.
enum NotLent {
    /// The error as the client reads it: the pool is full, or the statement
    /// was stopped while it waited.
    Whole(String),
    /// A worker did not start. Said without the function's name.
    NotStarted(String),
}

impl NotLent {
    fn told(self, name: &str) -> String {
        match self {
            NotLent::Whole(said) => said,
            NotLent::NotStarted(said) => told(name, &said),
        }
    }
}

/// What [`Pool::lease`] found under its lock.
enum Found {
    Idle(Worker),
    /// Room for a new one, and the one it replaces.
    Room(Option<Worker>),
}

impl State {
    /// The worker for `who`, if one can be had now.
    fn find(&mut self, who: &Who, fresh: bool, limit_mb: u64, workers: usize) -> Option<Found> {
        let ours = |w: &Worker| w.owner == who.owner && w.limit_mb == limit_mb;
        if !fresh {
            // The one this statement used, with its globals; then one whose
            // statement is over.
            let same = |w: &Worker| ours(w) && who.statement.is_some() && w.statement == who.statement;
            let over = |w: &Worker| ours(w) && w.statement.is_none_or(|id| !STATEMENTS.contains_key(&id));
            if let Some(at) = self.idle.iter().position(same).or_else(|| self.idle.iter().position(over)) {
                return Some(Found::Idle(self.idle.swap_remove(at)));
            }
        }
        if self.all.len() + self.starting < workers {
            return Some(Found::Room(None));
        }
        // One of a statement that still runs loses its globals, which it was
        // never promised; better than a new process.
        if !fresh && let Some(at) = self.idle.iter().position(ours) {
            return Some(Found::Idle(self.idle.swap_remove(at)));
        }
        let longest = (0..self.idle.len()).min_by_key(|i| self.idle[*i].idle_since)?;
        let old = self.idle.swap_remove(longest);
        self.all.retain(|s| !Arc::ptr_eq(s, &old.shared));
        Some(Found::Room(Some(old)))
    }

    /// Whether one more call of `database` may wait for a worker. On a
    /// `shared` server one database waits in half of the places at most, as
    /// it computes in half of the workers: else its calls turned away every
    /// other's.
    fn may_wait(&self, database: u64, shared: bool) -> bool {
        let own = self.waiting.get(&database).copied().unwrap_or(0);
        let most = if shared { WAITERS / 2 } else { WAITERS };
        own < most && self.waiting.values().sum::<usize>() < WAITERS
    }
}

impl Pool {
    /// A worker of `who`'s, waited for if need be. `fresh`: a new process.
    fn lease(&self, who: &Who, fresh: bool) -> Result<Lease, NotLent> {
        let give_up = Instant::now() + Duration::from_millis(super::timeout_ms()).max(START_TIME);
        let limit_mb = super::memory_limit_mb();
        let database = who.owner.0;
        let mut waited = false;
        let mut state = self.state.lock();
        let found = loop {
            let workers = super::workers();
            // One database computes in half of them at most, so that another
            // always finds one.
            if state.busy.get(&database).copied().unwrap_or(0) < (workers / 2).max(1)
                && let Some(found) = state.find(who, fresh, limit_mb, workers)
            {
                break Ok(found);
            }
            if !waited {
                if !state.may_wait(database, crate::core::policy_hooks::installed()) {
                    break Err(NotLent::Whole(NONE_FREE.to_string()));
                }
                *state.waiting.entry(database).or_default() += 1;
                waited = true;
            }
            self.freed.wait_for(&mut state, Duration::from_millis(50));
            if let Some(reason) = who.stopped() {
                break Err(NotLent::Whole(reason));
            }
            if Instant::now() >= give_up {
                break Err(NotLent::Whole(NONE_FREE.to_string()));
            }
        };
        if waited && let Some(count) = state.waiting.get_mut(&database) {
            *count -= 1;
            if *count == 0 {
                state.waiting.remove(&database);
            }
        }
        let found = found?;
        *state.busy.entry(database).or_default() += 1;
        if matches!(found, Found::Room(_)) {
            state.starting += 1;
        }
        drop(state);
        let mut lease = Lease { worker: None, database, usable: false };
        let mut worker = match found {
            Found::Idle(worker) => worker,
            Found::Room(replaced) => {
                drop(replaced);
                // `start` counts it among all: `starting` is over either way.
                struct Started;
                impl Drop for Started {
                    fn drop(&mut self) {
                        POOL.state.lock().starting -= 1;
                    }
                }
                let _started = Started;
                Worker::start(who.owner, who.statement, limit_mb).map_err(NotLent::NotStarted)?
            }
        };
        if who.statement.is_none() || worker.statement != who.statement {
            worker.statement = who.statement;
            worker.statements += 1;
            // Nothing to drop in one that has run nothing.
            worker.reset |= worker.answered || !worker.defined.is_empty();
        }
        lease.worker = Some(worker);
        Ok(lease)
    }

    /// Takes `worker` out of the count and ends it.
    fn forget(&self, worker: Worker) {
        self.state.lock().all.retain(|s| !Arc::ptr_eq(s, &worker.shared));
        self.freed.notify_one();
        drop(worker);
    }
}

/// Off the runtime's worker for as long as `f` waits for JavaScript. Not
/// `wal::blocking_io`: that lets the first few threads block where they are,
/// which is right for an `fdatasync` and wrong for a call of seconds.
fn off_runtime<R>(f: impl FnOnce() -> R) -> R {
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => tokio::task::block_in_place(f),
        _ => f(),
    }
}

/// An error of the pool's as the client reads it.
fn told(name: &str, said: &str) -> String {
    let colon = if said.starts_with("its ") { ":" } else { "" };
    format!("javascript function {name}{colon} {said}")
}

/// An error a worker answered, as the client may read it. The worker may not
/// be running the engine this server started, and an error's first words
/// decide its SQLSTATE: it always begins with the function, has no NUL (the
/// end of a field on the wire) and is no longer than the engine's own.
fn error_of(name: &str, said: &str) -> String {
    let said = wire::cut(said).replace('\0', "\u{fffd}");
    if said.starts_with("javascript function ") { said } else { told(name, &format!("answered: {said}")) }
}

/// Runs `call` (its `function` is filled in here) of `source` in a worker.
pub(super) fn call(source: &Source<'_>, call: &mut Call) -> Result<Arg, String> {
    let key = source.key();
    let who = who(&key);
    off_runtime(|| {
        let mut fresh = false;
        loop {
            let mut lease = POOL.lease(&who, fresh).map_err(|e| e.told(&source.name()))?;
            let worker = lease.worker.as_mut().expect("leased");
            match one_call(worker, &who, source, &key, call) {
                Ok((answer, spent)) => {
                    lease.usable = !spent;
                    return answer.map_err(|e| error_of(&source.name(), &e));
                }
                Err(Lost::Refused(said)) => {
                    lease.usable = true;
                    return Err(said);
                }
                Err(Lost::Ended { said, crash, again, stopped }) => {
                    if stopped && let Some(reason) = who.stopped() {
                        return Err(reason);
                    }
                    if crash {
                        // The function and the database, never the arguments.
                        log::error!("{} (database {})", told(&source.name(), &said), who.owner.0);
                    }
                    if again && !fresh {
                        fresh = true;
                        continue;
                    }
                    return Err(told(&source.name(), &said));
                }
            }
        }
    })
}

fn one_call(
    worker: &mut Worker,
    who: &Who,
    source: &Source<'_>,
    key: &[u8],
    call: &mut Call,
) -> Result<(Answer, bool), Lost> {
    let mut frames = Vec::new();
    let refused = Lost::Refused;
    let mut reset = worker.reset || worker.defined.len() >= KEPT_FUNCTIONS && !worker.defined.contains_key(key);
    // Without a statement known, no other is known to be the same.
    reset |= who.statement.is_none() && worker.answered_since_reset;
    let known = if reset { None } else { worker.defined.get(key).copied() };
    if reset {
        wire::frame(&mut frames, wire::RESET, |_| {}).map_err(refused)?;
    }
    call.function = match known {
        Some(id) => id,
        None => {
            // Asked once, as a worker is given it: one that has it was asked.
            let definition = source.definition().map_err(refused)?;
            let id = if reset { 0 } else { worker.defined.len() as u32 };
            wire::frame(&mut frames, wire::DEFINE, |out| {
                wire::put_u32(out, id);
                wire::put_definition(out, &definition);
            })
            .map_err(refused)?;
            id
        }
    };
    call.timeout_ms = u32::try_from(super::timeout_ms()).unwrap_or(0);
    let arguments = frames.len();
    wire::frame(&mut frames, wire::CALL, |out| wire::put_call(out, call)).map_err(refused)?;
    // The runtime could not hold them.
    if worker.limit_mb > 0 && ((frames.len() - arguments) as u64) > worker.limit_mb.saturating_mul(1 << 20) {
        return Err(Lost::Refused(told(&source.name(), "ran out of memory (js.memory_limit_mb)")));
    }
    if reset {
        worker.defined.clear();
        worker.reset = false;
        worker.answered_since_reset = false;
    }
    if known.is_none() {
        worker.defined.insert(key.into(), call.function);
    }
    worker.ask(&frames, who.signal.clone(), call.letter)
}

/// `definition` compiles.
pub(super) fn check(definition: &Definition) -> Result<(), String> {
    let mut key = definition.name.clone().into_bytes();
    key.extend_from_slice(definition.body.as_bytes());
    let who = who(&key);
    off_runtime(|| {
        let mut fresh = false;
        loop {
            let mut lease = POOL.lease(&who, fresh).map_err(|e| e.told(&definition.name))?;
            let worker = lease.worker.as_mut().expect("leased");
            let mut frames = Vec::new();
            wire::frame(&mut frames, wire::RESET, |_| {})?;
            wire::frame(&mut frames, wire::CHECK, |out| {
                wire::put_u32(out, u32::try_from(super::timeout_ms()).unwrap_or(0));
                wire::put_definition(out, definition);
            })?;
            worker.defined.clear();
            worker.answered_since_reset = false;
            let asked = worker.ask(&frames, who.signal.clone(), b'n');
            // What the text left behind is not the next statement's.
            worker.reset = true;
            match asked {
                Ok((answer, spent)) => {
                    lease.usable = !spent;
                    return answer.map(|_| ()).map_err(|e| error_of(&definition.name, &e));
                }
                Err(Lost::Refused(said)) => return Err(said),
                Err(Lost::Ended { again: true, .. }) if !fresh => fresh = true,
                Err(Lost::Ended { said, stopped, .. }) => {
                    let reason = if stopped { who.stopped() } else { None };
                    return Err(reason.unwrap_or_else(|| told(&definition.name, &said)));
                }
            }
        }
    })
}

// --- The watch thread -----------------------------------------------------

static WATCH: Mutex<()> = Mutex::new(());
static WAKE: Condvar = Condvar::new();
static ASLEEP: AtomicBool = AtomicBool::new(false);

/// Starts the watch thread with the first worker.
fn watch() {
    static STARTED: AtomicBool = AtomicBool::new(false);
    if STARTED.swap(true, Ordering::AcqRel) {
        return;
    }
    if let Err(e) = std::thread::Builder::new().name("rdb-js-watch".to_string()).spawn(watching) {
        // Without it nothing would stop a call: the next worker tries again.
        STARTED.store(false, Ordering::Release);
        log::error!("the thread that watches JavaScript worker processes could not start: {e}");
    }
}

fn watching() {
    let mut quiet = 0u32;
    let mut tick = 0u64;
    let mut all: Vec<Arc<Shared>> = Vec::new();
    loop {
        all.clear();
        all.extend(POOL.state.lock().all.iter().cloned());
        let mut working = false;
        for worker in &all {
            let look = tick.is_multiple_of(10);
            if look && let Some(bytes) = resident(worker.pid) {
                worker.resident.store(bytes, Ordering::Relaxed);
            }
            let mut busy = worker.busy.lock();
            if !busy.on || busy.killed != Killed::No {
                continue;
            }
            working = true;
            if busy.kill_at.is_some_and(|at| Instant::now() >= at) {
                worker.kill(&mut busy, Killed::Time);
            } else if busy.signal.as_ref().is_some_and(|s| s.tripped().is_some()) {
                worker.kill(&mut busy, Killed::Statement);
            } else if worker.cap > 0 && worker.resident.load(Ordering::Relaxed) > worker.cap {
                worker.kill(&mut busy, Killed::Memory);
            }
        }
        all.clear();
        tick += 1;
        quiet = if working { 0 } else { quiet + 1 };
        if tick.is_multiple_of(100) || quiet > 100 {
            end_idle(IDLE);
        }
        if quiet <= 100 {
            std::thread::sleep(TICK);
            continue;
        }
        // Nothing for a second: until a call begins, or an idle worker's time
        // is up.
        let mut asleep = WATCH.lock();
        ASLEEP.store(true, Ordering::SeqCst);
        std::sync::atomic::fence(Ordering::SeqCst);
        let state = POOL.state.lock();
        let (none, begun) = (state.all.is_empty(), state.all.iter().any(|w| w.busy.lock().on));
        drop(state);
        if !begun {
            WAKE.wait_for(&mut asleep, if none { Duration::from_secs(3600) } else { Duration::from_secs(5) });
        }
        ASLEEP.store(false, Ordering::SeqCst);
        drop(asleep);
        tick = 0;
        // A few looks, and back unless something runs.
        quiet = 90;
    }
}

/// Ends the workers idle for `long`; how many there were.
fn end_idle(long: Duration) -> usize {
    let mut over = Vec::new();
    {
        let mut state = POOL.state.lock();
        let mut at = 0;
        while at < state.idle.len() {
            if state.idle[at].idle_since.elapsed() >= long {
                let worker = state.idle.swap_remove(at);
                state.all.retain(|s| !Arc::ptr_eq(s, &worker.shared));
                over.push(worker);
            } else {
                at += 1;
            }
        }
    }
    over.len()
}

/// What only that process holds, in bytes: the server's executable, which
/// they share, is not a worker's use.
#[cfg(target_os = "linux")]
fn resident(pid: u32) -> Option<u64> {
    static PAGE: LazyLock<u64> = LazyLock::new(|| {
        // SAFETY: reads a constant of the system.
        unsafe { libc::sysconf(libc::_SC_PAGESIZE) }.max(4096) as u64
    });
    let text = std::fs::read_to_string(format!("/proc/{pid}/statm")).ok()?;
    let mut pages = text.split_whitespace().skip(1).map(|n| n.parse::<u64>().unwrap_or(0));
    let (resident, shared) = (pages.next()?, pages.next()?);
    Some(resident.saturating_sub(shared) * *PAGE)
}

#[cfg(target_os = "macos")]
fn resident(pid: u32) -> Option<u64> {
    // SAFETY: the struct is plain integers, and the call is told its size.
    unsafe {
        let mut info: libc::proc_taskinfo = std::mem::zeroed();
        let size = std::mem::size_of::<libc::proc_taskinfo>() as libc::c_int;
        let got = libc::proc_pidinfo(pid as libc::c_int, libc::PROC_PIDTASKINFO, 0, (&mut info as *mut libc::proc_taskinfo).cast(), size);
        (got == size).then_some(info.pti_resident_size)
    }
}

/// On Windows the job limits what a worker commits.
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn resident(_pid: u32) -> Option<u64> {
    None
}

// --- For the rest of the server -------------------------------------------

static ENDED_TIME: AtomicU64 = AtomicU64::new(0);
static ENDED_STATEMENT: AtomicU64 = AtomicU64::new(0);
static ENDED_MEMORY: AtomicU64 = AtomicU64::new(0);
static ENDED_CRASH: AtomicU64 = AtomicU64::new(0);

pub(super) fn stats() -> super::WorkerStats {
    super::WorkerStats {
        workers: POOL.state.lock().all.len() as u64,
        ended_time: ENDED_TIME.load(Ordering::Relaxed),
        ended_statement: ENDED_STATEMENT.load(Ordering::Relaxed),
        ended_memory: ENDED_MEMORY.load(Ordering::Relaxed),
        ended_crash: ENDED_CRASH.load(Ordering::Relaxed),
    }
}

pub(super) fn resident_bytes() -> u64 {
    POOL.state.lock().all.iter().map(|w| w.resident.load(Ordering::Relaxed)).sum()
}

pub(super) fn drop_idle() -> usize {
    end_idle(Duration::ZERO)
}

/// Ends every worker. A call being answered fails as one stopped with its
/// statement; a later call starts a worker again.
pub(super) fn stop() {
    end_idle(Duration::ZERO);
    let busy: Vec<Arc<Shared>> = POOL.state.lock().all.clone();
    for worker in busy {
        {
            let mut state = worker.busy.lock();
            if state.killed == Killed::No {
                worker.kill(&mut state, Killed::Statement);
            }
        }
        let _ = worker.child.lock().wait();
    }
}

/// The process ids of the workers there are, for tests.
pub(super) fn pids() -> Vec<u32> {
    POOL.state.lock().all.iter().map(|w| w.pid).collect()
}

/// A Windows job object a worker: it ends the worker when the server's
/// handle closes, however the server ended, and limits its memory.
#[cfg(windows)]
mod job {
    use core::ffi::c_void;
    use std::os::windows::io::AsRawHandle;

    #[repr(C)]
    #[derive(Default)]
    struct Limits {
        // JOBOBJECT_BASIC_LIMIT_INFORMATION
        per_process_user_time: i64,
        per_job_user_time: i64,
        flags: u32,
        minimum_working_set: usize,
        maximum_working_set: usize,
        active_processes: u32,
        affinity: usize,
        priority_class: u32,
        scheduling_class: u32,
        // IO_COUNTERS
        io: [u64; 6],
        process_memory: usize,
        job_memory: usize,
        peak_process_memory: usize,
        peak_job_memory: usize,
    }

    // kernel32 is linked into every Windows binary.
    unsafe extern "system" {
        fn CreateJobObjectW(attributes: *const c_void, name: *const u16) -> *mut c_void;
        fn SetInformationJobObject(job: *mut c_void, class: i32, information: *const c_void, length: u32) -> i32;
        fn AssignProcessToJobObject(job: *mut c_void, process: *mut c_void) -> i32;
        fn CloseHandle(handle: *mut c_void) -> i32;
    }

    pub(super) struct Job(*mut c_void);

    // SAFETY: a handle is a number any thread may use.
    unsafe impl Send for Job {}
    unsafe impl Sync for Job {}

    impl Job {
        pub(super) fn of(child: &std::process::Child, cap: u64) -> Job {
            const EXTENDED_LIMITS: i32 = 9;
            const PROCESS_MEMORY: u32 = 0x100;
            const KILL_ON_CLOSE: u32 = 0x2000;
            let mut limits = Limits { flags: KILL_ON_CLOSE, ..Limits::default() };
            if cap > 0 {
                limits.flags |= PROCESS_MEMORY;
                limits.process_memory = cap as usize;
            }
            // SAFETY: the struct is laid out as the call reads it, with its
            // size; both handles are open.
            unsafe {
                let job = CreateJobObjectW(std::ptr::null(), std::ptr::null());
                if !job.is_null() {
                    let size = std::mem::size_of::<Limits>() as u32;
                    SetInformationJobObject(job, EXTENDED_LIMITS, (&limits as *const Limits).cast(), size);
                    AssignProcessToJobObject(job, child.as_raw_handle().cast());
                }
                Job(job)
            }
        }
    }

    impl Drop for Job {
        fn drop(&mut self) {
            if !self.0.is_null() {
                // SAFETY: made above and closed once.
                unsafe { CloseHandle(self.0) };
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_workers_words_choose_no_code() {
        assert_eq!(error_of("f", "javascript function f: Error: no"), "javascript function f: Error: no");
        for said in ["RDB02: stale shard map", "57P03: not ready", "canceling statement due to user request"] {
            let told = error_of("f", said);
            assert_eq!(told, format!("javascript function f answered: {said}"));
            assert_eq!(crate::pgwire::sqlstate_for(&told), "38000");
        }
        assert_eq!(error_of("f", "javascript function f: a\0b"), "javascript function f: a\u{fffd}b");
        assert!(error_of("f", &"\0".repeat(1 << 20)).len() < 4 * wire::LONGEST_ERROR);
    }

    #[test]
    fn a_full_pool_and_a_stopped_statement_have_their_own_codes() {
        use crate::core::cancel::CancelReason;
        let signal = Arc::new(StatementCancel::new(None));
        let who = Who { owner: (0, 0), statement: None, signal: Some(signal.clone()) };
        assert_eq!(who.stopped(), None);
        signal.flag(CancelReason::Deadlock);
        assert_eq!(crate::pgwire::sqlstate_for(&who.stopped().unwrap()), "40P01");
        let full = NotLent::Whole(NONE_FREE.to_string()).told("f");
        assert_eq!(crate::pgwire::sqlstate_for(&full), "53000");
    }

    #[test]
    fn one_database_leaves_places_to_wait_to_the_others() {
        let mut state = State::default();
        assert!(state.may_wait(1, true));
        state.waiting.insert(1, WAITERS / 2 - 1);
        assert!(state.may_wait(1, true));
        state.waiting.insert(1, WAITERS / 2);
        assert!(!state.may_wait(1, true), "its half is taken");
        assert!(state.may_wait(1, false), "a server of one's own has no halves");
        assert!(state.may_wait(2, true), "another database has its own");
        state.waiting.insert(2, WAITERS / 2);
        for (database, shared) in [(1, true), (2, true), (3, true), (1, false), (3, false)] {
            assert!(!state.may_wait(database, shared), "{database} {shared}: every place is taken");
        }
    }

    /// Turned away at once and counted nowhere, so its places come back.
    #[test]
    fn a_call_with_no_place_to_wait_is_refused_at_once() {
        let pool = Pool { state: Mutex::new(State::default()), freed: Condvar::new() };
        {
            let mut state = pool.state.lock();
            state.busy.insert(1, usize::MAX);
            state.waiting.insert(1, WAITERS);
        }
        let who = Who { owner: (1, 0), statement: None, signal: None };
        let refused = pool.lease(&who, false).err();
        assert!(matches!(refused, Some(NotLent::Whole(said)) if said == NONE_FREE));
        let state = pool.state.lock();
        assert_eq!((state.busy.get(&1), state.waiting.get(&1)), (Some(&usize::MAX), Some(&WAITERS)));
    }
}
