//! The columnar engine's worker threads: one set for the process, started
//! by the first query that has work for them and parked between queries.
//!
//! Work is offered as a closure that any number of threads may run at once
//! (each taking items until none is left). Whoever offers it runs it too,
//! so it is finished even when every worker is busy, and an operator inside
//! a worker may offer work of its own. Offers are served in turn: with
//! several queries running, each gets its share of the workers.

use std::any::Any;
use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, PoisonError};

use crate::core::statement_clock::{self, StatementClock};

type Work<'a> = dyn Fn() + Sync + 'a;

/// An offer: the closure, and the workers inside it.
struct Job {
    work: *const Work<'static>,
    /// The statement the work is for.
    room: Option<Arc<super::room::Room>>,
    /// Its instants and its time zone.
    clock: Option<StatementClock>,
    state: Mutex<State>,
    done: Condvar,
}

#[derive(Default)]
struct State {
    running: usize,
    panic: Option<Box<dyn Any + Send>>,
}

// SAFETY: `work` points at a `Sync` closure, and [`share`] keeps it alive
// for as long as any thread may call it.
unsafe impl Send for Job {}
// SAFETY: as above.
unsafe impl Sync for Job {}

/// The offers that still want workers, each with how many more.
struct Pool {
    offers: Mutex<VecDeque<(Arc<Job>, usize)>>,
    more: Condvar,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    // Nothing runs under these locks that can leave them half changed.
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

static POOL: OnceLock<&'static Pool> = OnceLock::new();

/// The server is quiet: the workers, if there are any, hand the memory
/// they hold on to back.
pub fn quiet() {
    if let Some(pool) = POOL.get() {
        pool.more.notify_all();
    }
}

/// A worker's stack: an expression is computed as deep as it is nested, and
/// one the statement's own thread has room for should not end on a helper's.
const STACK: usize = 8 << 20;

fn pool() -> &'static Pool {
    POOL.get_or_init(|| {
        let pool: &'static Pool = Box::leak(Box::new(Pool { offers: Mutex::default(), more: Condvar::new() }));
        for i in 1..super::run::threads() {
            // One that does not start is one worker fewer.
            let _ = std::thread::Builder::new().name(format!("rdb-col-{i}")).stack_size(STACK).spawn(move || worker(pool));
        }
        pool
    })
}

fn worker(pool: &'static Pool) {
    let mut offers = lock(&pool.offers);
    loop {
        let Some((job, wanted)) = offers.pop_front() else {
            offers = pool.more.wait(offers).unwrap_or_else(PoisonError::into_inner);
            if offers.is_empty() {
                // Woken by [`quiet`] (or too late): what this thread's last
                // queries freed goes back, once a quiet spell.
                drop(offers);
                crate::idle_trim::on_worker_park();
                offers = lock(&pool.offers);
            }
            continue;
        };
        // Counted in under the offers' lock: once an offer is withdrawn,
        // nobody new is in it.
        lock(&job.state).running += 1;
        if wanted > 1 {
            offers.push_back((job.clone(), wanted - 1));
        }
        drop(offers);
        // SAFETY: counted in above, and `share` does not return before this
        // thread is counted out.
        let ended = catch_unwind(AssertUnwindSafe(|| {
            statement_clock::on_thread(job.clock, || super::room::within(job.room.clone(), || unsafe { (*job.work)() }))
        }));
        {
            let mut state = lock(&job.state);
            state.running -= 1;
            if let Err(p) = ended {
                state.panic.get_or_insert(p);
            }
            job.done.notify_all();
        }
        drop(job);
        offers = lock(&pool.offers);
    }
}

/// Runs `work` on this thread and on up to `helpers` workers at once, and
/// returns when every one of them has come out of it. A panic in any is
/// this thread's.
pub fn share(helpers: usize, work: &Work<'_>) {
    if helpers == 0 {
        return work();
    }
    let pool = pool();
    // SAFETY: only the lifetime changes. The job is withdrawn and empty
    // before this function ends, whichever way it does.
    let work_for_all = unsafe { std::mem::transmute::<*const Work<'_>, *const Work<'static>>(work) };
    let job = Arc::new(Job {
        work: work_for_all,
        room: super::room::current(),
        clock: statement_clock::current(),
        state: Mutex::default(),
        done: Condvar::new(),
    });
    lock(&pool.offers).push_back((job.clone(), helpers));
    if helpers == 1 { pool.more.notify_one() } else { pool.more.notify_all() }
    let mine = catch_unwind(AssertUnwindSafe(work));
    lock(&pool.offers).retain(|(j, _)| !Arc::ptr_eq(j, &job));
    let mut state = lock(&job.state);
    while state.running > 0 {
        state = job.done.wait(state).unwrap_or_else(PoisonError::into_inner);
    }
    let theirs = state.panic.take();
    drop(state);
    if let Some(p) = mine.err().or(theirs) {
        resume_unwind(p);
    }
}
