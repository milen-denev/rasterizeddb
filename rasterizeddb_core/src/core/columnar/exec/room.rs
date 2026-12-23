//! What a columnar statement holds in memory, and when it has to stop.
//!
//! A statement's operators say what they hold at coarse points (a build
//! side, the groups after a piece), never per allocation. What every
//! statement of the process holds together is kept under a limit: a GROUP BY
//! or a join that would pass it writes its rows to a file in parts instead
//! ([`super::spill`]). The same numbers are charged to the statement's signal
//! (`core::cancel`), so `statement_memory` and the memory guard see a
//! columnar statement as they see any other.
//!
//! Some operators have no such way out: a window over one partition, the
//! values a median is taken of, a join's rows where they are asked for
//! whole. A statement whose operators hold far more than there is room for
//! is ended ([`grown`], [`hold`], [`may_stay`]) before the server is.
//!
//! The room is the thread's own while it works for the statement: the pool
//! hands it to the workers that take part ([`super::pool::share`]).

use std::cell::{Cell, RefCell};
use std::path::PathBuf;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use super::value::Batch;
use crate::core::cancel::StatementCancel;

/// What all columnar statements hold.
static HELD: AtomicI64 = AtomicI64::new(0);
/// The limit of [`HELD`] (`analytics.memory_mb`, `RDB_COLUMNAR_MEMORY`); 0: worked out ([`limit`]).
static LIMIT: AtomicU64 = AtomicU64::new(0);
/// Bytes written to spill files since the server started.
pub static SPILLED: AtomicU64 = AtomicU64::new(0);

/// The files one database's statements wrote rows to, and their bytes,
/// since the server started (`pg_stat_database`).
#[derive(Default)]
pub struct Spilled {
    pub files: AtomicU64,
    pub bytes: AtomicU64,
}

static BY_DATABASE: std::sync::LazyLock<parking_lot::Mutex<std::collections::HashMap<PathBuf, Arc<Spilled>>>> =
    std::sync::LazyLock::new(Default::default);

/// The counters of the database kept at `dir`.
pub fn spilled(dir: &std::path::Path) -> Arc<Spilled> {
    BY_DATABASE.lock().entry(dir.to_path_buf()).or_default().clone()
}

/// Sets what columnar statements may hold together, in bytes; 0 for half
/// of `--memory-limit`, or without one of the memory there is.
pub fn set_limit(bytes: u64) {
    LIMIT.store(bytes, Ordering::Relaxed);
}

/// What columnar statements may hold together before they write to files.
pub fn limit() -> u64 {
    static GIVEN: OnceLock<u64> = OnceLock::new();
    match LIMIT.load(Ordering::Relaxed) {
        0 => {}
        set => return set,
    }
    match *GIVEN.get_or_init(|| {
        std::env::var("RDB_COLUMNAR_MEMORY").ok().and_then(|v| crate::core::memory_guard::parse_limit(&v)).unwrap_or(0)
    }) {
        0 => {}
        set => return set,
    }
    memory() / 2
}

/// The memory there is: `--memory-limit`, or the machine's (the cgroup's).
fn memory() -> u64 {
    static MEMORY: OnceLock<u64> = OnceLock::new();
    match crate::core::memory_guard::limit() {
        0 => *MEMORY.get_or_init(|| crate::core::memory_guard::available_memory().unwrap_or(8 << 30)),
        set => set,
    }
}

/// What the whole process may still grow by before it fills 85% of
/// [`memory`]: indexes, caches and the row engine's statements count too, and
/// so does what the allocator keeps. Measured at most every 10 ms.
fn process_left() -> u64 {
    static BEGAN: OnceLock<std::time::Instant> = OnceLock::new();
    static NEXT: AtomicU64 = AtomicU64::new(0);
    static TRIM: AtomicU64 = AtomicU64::new(0);
    static LEFT: AtomicU64 = AtomicU64::new(u64::MAX);
    let now = BEGAN.get_or_init(std::time::Instant::now).elapsed().as_millis() as u64;
    let turn = |at: &AtomicU64, every: u64| {
        let due = at.load(Ordering::Relaxed);
        now >= due && at.compare_exchange(due, now + every, Ordering::Relaxed, Ordering::Relaxed).is_ok()
    };
    if turn(&NEXT, 10)
        && let Some(own) = crate::core::memory_guard::held_bytes()
    {
        let most = memory() / 100 * 85;
        let mut left = most.saturating_sub(own);
        // What statements freed and the allocator kept is handed back
        // before anyone is told that there is little.
        if left < memory() / 4 && turn(&TRIM, 250) {
            crate::release_freed_memory();
            left = most.saturating_sub(crate::core::memory_guard::held_bytes().unwrap_or(own));
        }
        LEFT.store(left, Ordering::Relaxed);
    }
    LEFT.load(Ordering::Relaxed)
}

pub struct Room {
    cancel: Option<Arc<StatementCancel>>,
    /// Bytes held by the operators running now, and by results kept until
    /// the statement ends.
    held: AtomicI64,
    kept: AtomicI64,
    /// Where a file of its rows may lie: the database's own directory.
    pub dir: Option<PathBuf>,
    pub spilled: Option<Arc<Spilled>>,
    /// On a shared server the storage limit of the statement's database.
    pub shared: OnceLock<u64>,
    /// Bytes it wrote to files, and how many it may.
    written: AtomicU64,
    writes_most: OnceLock<u64>,
    /// Acts as if little were left: tests of what goes to files.
    forced: std::sync::atomic::AtomicBool,
    /// A room of its own, in bytes (0: none): tests of what is refused.
    given: AtomicU64,
}

impl Room {
    pub fn new(cancel: Option<Arc<StatementCancel>>, dir: Option<PathBuf>) -> Arc<Room> {
        let spilled = dir.as_deref().map(spilled);
        Arc::new(Room {
            cancel,
            held: AtomicI64::new(0),
            kept: AtomicI64::new(0),
            dir,
            spilled,
            shared: OnceLock::new(),
            written: AtomicU64::new(0),
            writes_most: OnceLock::new(),
            forced: Default::default(),
            given: Default::default(),
        })
    }

    /// From now on as if little were left.
    pub fn force(&self) {
        self.forced.store(true, Ordering::Relaxed);
    }

    /// Has no more than `bytes` from now on.
    #[cfg(test)]
    pub fn give(&self, bytes: u64) {
        self.given.store(bytes, Ordering::Relaxed);
    }

    /// `bytes` more to files, or the error of a statement that would fill
    /// the disk its database's log is on, and stop every commit.
    fn to_file(&self, bytes: u64) -> Result<(), String> {
        let written = self.written.fetch_add(bytes, Ordering::Relaxed) + bytes;
        let most = *self.writes_most.get_or_init(|| files_most(self.dir.as_deref()));
        if written > most {
            return Err(format!(
                "53400: temporary files of this statement would hold more than {} MB (RDB_COLUMNAR_TEMP_BYTES)",
                most >> 20
            ));
        }
        Ok(())
    }

    fn add(&self, bytes: i64) {
        HELD.fetch_add(bytes, Ordering::Relaxed);
        if let Some(c) = &self.cancel {
            if bytes >= 0 { c.charge(bytes as u64) } else { c.give_back(bytes.unsigned_abs()) }
        }
    }

    fn check(&self) -> Result<(), String> {
        match self.cancel.as_ref().and_then(|c| c.tripped()) {
            Some(why) => Err(why.eval_error().to_string()),
            None => Ok(()),
        }
    }

    /// What this statement could hold were it alone.
    fn most(&self) -> u64 {
        let all = match self.given.load(Ordering::Relaxed) {
            0 => limit(),
            given => given,
        };
        match self.cancel.as_ref().map_or(0, |c| c.memory_budget()) {
            0 => all,
            budget => all.min(budget / 4 * 3),
        }
    }

    /// The error of a statement that is to stop, or that holds more than it
    /// may: twice what it could alone, or, while the process has nothing
    /// left, `own` bytes (`None`: all it holds) that are a sixteenth of that
    /// or more. One that holds less is not what fills the memory.
    fn may_stay(&self, own: Option<u64>) -> Result<(), String> {
        self.check()?;
        if !stops() {
            return Ok(());
        }
        let (held, most) = (self.held.load(Ordering::Relaxed).max(0) as u64, self.most());
        if held >= most.saturating_mul(2) || own.unwrap_or(held) >= (most / 16).max(1) && process_left() == 0 {
            return Err(format!(
                "out of memory: this statement held more than there is room for: {} MB of rows, with {} MB for \
                 columnar queries (RDB_COLUMNAR_MEMORY, analytics.memory_mb)",
                held >> 20,
                most >> 20
            ));
        }
        Ok(())
    }

    /// What this statement may still take before it is to write to a file.
    fn left(&self) -> u64 {
        let all = limit() as i64 - HELD.load(Ordering::Relaxed);
        let own = match self.cancel.as_ref().map_or(0, |c| c.memory_budget()) {
            0 => i64::MAX,
            // Its own budget ends it: the files come before that.
            budget => (budget / 4 * 3) as i64 - self.held.load(Ordering::Relaxed) - self.kept.load(Ordering::Relaxed),
        };
        let left = (all.min(own).max(0) as u64).min(process_left());
        match self.given.load(Ordering::Relaxed) {
            0 => left,
            given => left.min(given.saturating_sub(self.held.load(Ordering::Relaxed).max(0) as u64)),
        }
    }
}

impl Drop for Room {
    fn drop(&mut self) {
        let left = *self.held.get_mut() + *self.kept.get_mut();
        self.add(-left);
    }
}

/// The most bytes a statement writes to files: `RDB_COLUMNAR_TEMP_BYTES` (0:
/// no limit), or half of what is free where they lie when it begins to.
fn files_most(dir: Option<&std::path::Path>) -> u64 {
    static GIVEN: OnceLock<Option<u64>> = OnceLock::new();
    match GIVEN.get_or_init(|| std::env::var("RDB_COLUMNAR_TEMP_BYTES").ok().and_then(|v| crate::core::write_floor::parse_size(&v))) {
        Some(0) => u64::MAX,
        Some(most) => *most,
        None => crate::core::write_floor::available_bytes(&super::spill::dir_of(dir).to_string_lossy()).map_or(u64::MAX, |free| free / 2),
    }
}

/// Says that the statement is about to write `bytes` to a file
/// ([`Room::to_file`]).
pub fn to_file(bytes: u64) -> Result<(), String> {
    with(|r| r.to_file(bytes)).unwrap_or(Ok(()))
}

/// The count of a file this thread's statement makes
/// ([`crate::core::temp_files`]).
pub fn on_files() -> crate::core::temp_files::OnFiles {
    let room = current();
    let dir = room.as_ref().and_then(|r| r.dir.as_deref());
    let shared = room.as_ref().and_then(|r| r.shared.get().copied());
    crate::core::temp_files::OnFiles::new(super::spill::dir_of(dir), dir, shared)
}

thread_local!(static ROOM: RefCell<Option<Arc<Room>>> = const { RefCell::new(None) });

/// The room of the statement this thread works for.
pub fn current() -> Option<Arc<Room>> {
    ROOM.with(|r| r.borrow().clone())
}

/// `f` with `room` as this thread's, and its statement's cancel signal with
/// it: what the workers compute asks that (`cancel::turn`).
pub fn within<R>(room: Option<Arc<Room>>, f: impl FnOnce() -> R) -> R {
    struct Back(Option<Arc<Room>>);
    impl Drop for Back {
        fn drop(&mut self) {
            ROOM.with(|r| *r.borrow_mut() = self.0.take());
        }
    }
    let signal = room.as_ref().and_then(|r| r.cancel.clone());
    let _back = Back(ROOM.with(|r| r.replace(room)));
    crate::core::cancel::on_thread(signal, f)
}

fn with<R>(f: impl FnOnce(&Room) -> R) -> Option<R> {
    ROOM.with(|r| r.borrow().as_deref().map(f))
}

/// The error the statement must end with, when it must.
pub fn check() -> Result<(), String> {
    with(Room::check).unwrap_or(Ok(()))
}

/// Says that the running operator holds `bytes` more (or fewer). What it
/// holds is taken as let go of when its result is handed on ([`Frame`]).
pub fn take(bytes: i64) {
    if bytes != 0 {
        with(|r| {
            r.held.fetch_add(bytes, Ordering::Relaxed);
            r.add(bytes);
        });
    }
}

/// `RDB_COLUMNAR_MEMORY_STOP=0`: no statement is ended for what it holds.
fn stops() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| !std::env::var("RDB_COLUMNAR_MEMORY_STOP").is_ok_and(|v| v.trim() == "0"))
}

/// [`take`], for rows an operator gathers and cannot write to a file: ends
/// the statement when it holds too much ([`Room::may_stay`]). (A join's or a
/// cross join's rows may be many times those it reads: they took a machine's
/// whole memory.)
pub fn grown(bytes: usize) -> Result<(), String> {
    take(bytes as i64);
    with(|r| r.may_stay(None)).unwrap_or(Ok(()))?;
    fits(0)
}

/// [`grown`] for an operator that has said what it holds, `own` bytes, in a
/// statement of which other parts have gone to files: with nothing left in
/// the process, only what the operator itself holds is asked.
pub fn may_stay(own: usize) -> Result<(), String> {
    with(|r| r.may_stay(Some(own as u64))).unwrap_or(Ok(()))
}

/// Bytes an operator holds beside its rows, given back when this is dropped.
/// (Not to be kept past the operator's end, where [`Frame`] settles what it
/// holds.)
pub struct Hold(Option<Arc<Room>>, i64);

impl Drop for Hold {
    fn drop(&mut self) {
        if let Some(r) = &self.0 {
            r.held.fetch_sub(self.1, Ordering::Relaxed);
            r.add(-self.1);
        }
    }
}

/// Holds `bytes`, whatever there is room for.
pub fn holding(bytes: usize) -> Hold {
    take(bytes as i64);
    Hold(current(), bytes as i64)
}

/// Holds `bytes`, or ends the statement as [`grown`] does. To be asked before
/// they are allocated.
pub fn hold(bytes: usize) -> Result<Hold, String> {
    let held = holding(bytes);
    grown(0)?;
    Ok(held)
}

/// Whether there is room for `need` bytes more, and the statement may go on.
pub fn enough(need: usize) -> Result<(), String> {
    check()?;
    fits(need)
}

/// Whether the server has the memory for `need` bytes more of this
/// statement, and its database its part of it. The server is asked only when
/// little is left.
fn fits(need: usize) -> Result<(), String> {
    if !stops() {
        return Ok(());
    }
    let scarce = memory() / 4;
    if with(|_| process_left() <= scarce.saturating_add(need as u64)).unwrap_or(false) {
        return crate::core::large_memory::still_fits(need as u64);
    }
    Ok(())
}

/// Whether `bytes` more would be too much to hold.
pub fn over(bytes: u64) -> bool {
    with(|r| r.left() < bytes).unwrap_or(false)
}

/// Whether little is left and the asking operator, which holds `own` bytes,
/// has a good part of what is taken: it is to go on from a file. (One that
/// holds little would gain nothing by it.)
pub fn tight(own: usize) -> bool {
    tight_with(own, 0)
}

/// [`tight`] for an operator that will hold `soon` bytes more to go on in
/// memory (the words rows are sorted by, a join's table).
pub fn tight_with(own: usize, soon: usize) -> bool {
    with(|r| {
        r.forced.load(Ordering::Relaxed) && own > 0
            || r.left().saturating_sub(soon as u64) <= r.most() / 4 && (own + soon) as u64 >= r.most() / 16
    })
    .unwrap_or(false)
}

/// Whether the statement acts as if little were left ([`Room::force`]).
pub fn forced() -> bool {
    with(|r| r.forced.load(Ordering::Relaxed)).unwrap_or(false)
}

/// Tables whose statements act as if little were left ([`Room::force`]),
/// for tests of what goes to files: only theirs, so tests beside them run
/// as they would.
#[cfg(test)]
pub fn forced_for_tests() -> &'static std::sync::Mutex<std::collections::HashSet<String>> {
    static T: OnceLock<std::sync::Mutex<std::collections::HashSet<String>>> = OnceLock::new();
    T.get_or_init(Default::default)
}

/// Tables whose statements have a room of so many bytes ([`Room::give`]), for
/// tests of what is refused for want of it.
#[cfg(test)]
pub fn given_for_tests() -> &'static std::sync::Mutex<std::collections::HashMap<String, u64>> {
    static T: OnceLock<std::sync::Mutex<std::collections::HashMap<String, u64>>> = OnceLock::new();
    T.get_or_init(Default::default)
}

/// What this statement could hold were it alone.
pub fn most() -> u64 {
    with(Room::most).unwrap_or_else(limit)
}

/// What may still be held.
pub fn left() -> u64 {
    with(Room::left).unwrap_or(u64::MAX)
}

/// The most bytes of text one worker computes at a time: all of them
/// together a quarter of what the statement may hold.
pub fn piece_most() -> usize {
    (most() as usize / 4 / super::run::threads()).clamp(4 << 20, 64 << 20)
}

/// The longest string there is, as in PostgreSQL.
pub const TEXT_MOST: usize = 1_073_741_822;
pub const TEXT_TOO_LONG: &str = "54000: string buffer exceeds maximum allowed length (1073741823 bytes)";

thread_local! {
    /// The bytes of text a column of several rows may grow to: past them who
    /// asked ([`narrow`]) computes fewer rows at a time.
    static WIDEST: Cell<usize> = const { Cell::new(usize::MAX) };
    static TOO_WIDE: Cell<bool> = const { Cell::new(false) };
}

/// What `f` computes of some rows; `None` when a column of text grew past
/// [`piece_most`], and it is to be asked for fewer of them.
pub fn narrow<T>(f: impl FnOnce() -> Result<T, String>) -> Option<Result<T, String>> {
    struct Back(usize);
    impl Drop for Back {
        fn drop(&mut self) {
            WIDEST.set(self.0);
            TOO_WIDE.set(false);
        }
    }
    let back = Back(WIDEST.replace(piece_most()));
    let made = f();
    let wide = made.is_err() && too_wide();
    drop(back);
    if wide { None } else { Some(made) }
}

/// Whether the error on its way is only that of a column grown too large.
pub fn too_wide() -> bool {
    TOO_WIDE.get()
}

/// Asked before row `i` of `rows` is put to a column of text that holds
/// `bytes`: the error it must end with, when it must. Now and then the
/// statement is asked too: a function of a long text takes its time.
#[inline]
pub fn growing(i: usize, rows: usize, bytes: usize) -> Result<(), String> {
    if i % 256 == 255 {
        check()?;
        if bytes >= 64 << 20 {
            may_stay(bytes)?;
        }
    }
    if rows > 1 && bytes > WIDEST.get() {
        TOO_WIDE.set(true);
        return Err("a column of text grew too large".into());
    }
    if bytes > u32::MAX as usize - TEXT_MOST {
        return Err("53200: out of memory: a column of several GiB of text".into());
    }
    Ok(())
}

/// What one operator and those below it hold: when it ends, only its result
/// is left.
pub struct Frame(i64);

impl Frame {
    pub fn begin() -> Frame {
        Frame(with(|r| r.held.load(Ordering::Relaxed)).unwrap_or(0))
    }

    pub fn end(self, out: &[Batch]) -> Result<(), String> {
        with(|r| {
            let now = self.0 + out.iter().map(Batch::bytes).sum::<usize>() as i64;
            r.add(now - r.held.swap(now, Ordering::Relaxed));
            r.check()
        })
        .unwrap_or(Ok(()))
    }
}

/// A result kept until the statement ends.
pub fn keep(out: &[Batch]) {
    with(|r| {
        let bytes = out.iter().map(Batch::bytes).sum::<usize>() as i64;
        r.kept.fetch_add(bytes, Ordering::Relaxed);
        r.add(bytes);
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn held(r: &Room) -> i64 {
        r.held.load(Ordering::Relaxed) + r.kept.load(Ordering::Relaxed)
    }

    /// A statement writes no more to files than it may.
    #[test]
    fn files_have_a_limit() {
        let room = Room::new(None, None);
        room.writes_most.set(3 << 20).unwrap();
        within(Some(room), || {
            assert_eq!(to_file(2 << 20), Ok(()));
            let e = to_file(2 << 20).unwrap_err();
            assert!(e.starts_with("53400: temporary files of this statement would hold more than 3 MB"), "{e}");
        });
        assert!(files_most(None) > 0);
    }

    /// What was held is given back however its holder ends: done, refused,
    /// stopped, or with a panic; and the statement's own count with it.
    #[test]
    fn what_was_held_is_given_back() {
        let cancel = Arc::new(StatementCancel::new(None));
        let room = Room::new(Some(cancel.clone()), None);
        room.give(1 << 20);
        within(Some(room.clone()), || {
            {
                let _a = hold(1 << 19).unwrap();
                assert_eq!((held(&room), cancel.charged()), (1 << 19, 1 << 19));
                let e = hold(2 << 20).err().expect("more than twice the room");
                assert!(e.starts_with("out of memory: this statement held more than"), "{e}");
                assert_eq!(held(&room), 1 << 19, "what was refused is not held");
            }
            assert_eq!(held(&room), 0);
            let ended = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                super::super::run::par_map((0..64).collect(), |i: i32| {
                    let _held = holding(4096);
                    assert!(i != 40, "a worker that fails");
                })
            }));
            assert!(ended.is_err());
            assert_eq!(held(&room), 0, "a panic keeps what it held");
        });
        let stopped = Room::new(Some(Arc::new(StatementCancel::new(Some(std::time::Instant::now())))), None);
        within(Some(stopped.clone()), || assert!(hold(4096).is_err()));
        assert_eq!(held(&stopped), 0);
        // And what no one gave back goes with the statement.
        let room = Room::new(Some(cancel.clone()), None);
        within(Some(room.clone()), || take(12_345));
        assert_eq!(cancel.charged(), 12_345);
        drop(room);
        assert_eq!(cancel.charged(), 0);
    }
}
