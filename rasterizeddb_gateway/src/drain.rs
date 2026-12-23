//! How this process stops: what it still serves, counted, and the three
//! steps every front end follows.
//!
//! 1. **Closed**: nothing more is accepted. What was accepted already goes
//!    on, its login too.
//! 2. **Draining**: a connection with nothing under way is told and closed;
//!    one in a transaction ends with it.
//! 3. **Cut**: whatever is left is told (`57P01`) and closed at once: the
//!    drain's deadline passed, or a second stop was asked for.
//!
//! While a process that handed over to this one still lives, its sessions
//! are on the same shards and routes: [`Drain::old_process`] says so, and
//! no count here is the whole truth until it is gone.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, Waker};

/// What a client is told when its connection is closed by a stop.
pub const STOPPED: &str = "terminating connection: the gateway is shutting down";

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Stage {
    Serving,
    Closed,
    Draining,
    Cut,
}

/// One thing counted, until it is dropped.
pub struct Counted(Arc<AtomicUsize>);

impl Counted {
    fn on(count: &Arc<AtomicUsize>) -> Counted {
        count.fetch_add(1, Ordering::SeqCst);
        Counted(count.clone())
    }
}

impl Drop for Counted {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

#[derive(Default)]
struct Wakers {
    next: u64,
    of: HashMap<u64, Waker>,
}

pub struct Drain {
    stage: tokio::sync::watch::Sender<Stage>,
    cut: AtomicBool,
    wakers: Mutex<Wakers>,
    /// The native front end's servers, one per core.
    native: Mutex<Vec<rastcp::server::ShutdownHandle>>,
    native_sessions: Arc<AtomicUsize>,
    /// The cores' accept loops, and the connections they accepted.
    accepting: Arc<AtomicUsize>,
    accepted: Arc<AtomicUsize>,
    /// Configuration API: connections, and those of them whose request may
    /// use the store.
    api: Arc<AtomicUsize>,
    api_store: Arc<AtomicUsize>,
    store_closing: AtomicBool,
    kv: Arc<AtomicUsize>,
    /// Open forwarded connections, by the shard they reach.
    forwarded: Mutex<HashMap<Option<u32>, Arc<AtomicUsize>>>,
    #[cfg(unix)]
    old: Mutex<Option<Arc<crate::handover::Follow>>>,
}

impl Default for Drain {
    fn default() -> Drain {
        Drain {
            stage: tokio::sync::watch::Sender::new(Stage::Serving),
            cut: AtomicBool::new(false),
            wakers: Mutex::default(),
            native: Mutex::default(),
            native_sessions: Arc::default(),
            accepting: Arc::default(),
            accepted: Arc::default(),
            api: Arc::default(),
            api_store: Arc::default(),
            store_closing: AtomicBool::new(false),
            kv: Arc::default(),
            forwarded: Mutex::default(),
            #[cfg(unix)]
            old: Mutex::default(),
        }
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

impl Drain {
    pub fn stage(&self) -> Stage {
        *self.stage.borrow()
    }

    /// Returns once `stage` is reached.
    pub async fn reached(&self, stage: Stage) {
        let mut rx = self.stage.subscribe();
        let over = rx.wait_for(|s| *s >= stage).await.is_err();
        if over {
            std::future::pending::<()>().await;
        }
    }

    /// Moves on to `stage`, never back.
    pub fn go(&self, stage: Stage) {
        self.stage.send_if_modified(|s| {
            let on = *s < stage;
            if on {
                *s = stage;
            }
            on
        });
        if stage >= Stage::Closed {
            for server in lock(&self.native).iter() {
                server.stop_accepting();
            }
        }
        if stage == Stage::Cut {
            self.cut.store(true, Ordering::SeqCst);
            let wakers = std::mem::take(&mut lock(&self.wakers).of);
            for w in wakers.into_values() {
                w.wake();
            }
        }
    }

    /// `serving` until it ends (`Some`), or everything left is closed
    /// (`None`). Costs its session one entry when it begins and one load
    /// each time it runs.
    pub fn uncut<F: Future + Unpin>(&self, serving: F) -> Uncut<'_, F> {
        Uncut { drain: self, id: None, serving }
    }

    pub fn is_cut(&self) -> bool {
        self.cut.load(Ordering::SeqCst)
    }

    pub fn native_server(&self, server: rastcp::server::ShutdownHandle) {
        let mut all = lock(&self.native);
        if self.stage() >= Stage::Closed {
            server.stop_accepting();
        }
        all.push(server);
    }

    /// An accept loop of the PostgreSQL front end, until it ends.
    pub fn accept_loop(&self) -> Counted {
        Counted::on(&self.accepting)
    }

    pub fn accept_loops(&self) -> usize {
        self.accepting.load(Ordering::SeqCst)
    }

    /// A connection one of them accepted, from that moment to its end.
    pub fn accepted(&self) -> Counted {
        Counted::on(&self.accepted)
    }

    pub fn accepted_open(&self) -> usize {
        self.accepted.load(Ordering::SeqCst)
    }

    pub fn native_session(&self) -> Counted {
        Counted::on(&self.native_sessions)
    }

    pub fn kv_connection(&self) -> Counted {
        Counted::on(&self.kv)
    }

    pub fn api_connection(&self) -> Counted {
        Counted::on(&self.api)
    }

    /// A request that may use the configuration store, until dropped;
    /// `None` once the store is being closed for another process.
    pub fn store_request(&self) -> Option<Counted> {
        // Counted first, then looked at: `close_store` marks first, then
        // counts. One of the two sees the other.
        let counted = Counted::on(&self.api_store);
        (!self.store_closing.load(Ordering::SeqCst)).then_some(counted)
    }

    /// No request starts on the store from here on; waits for those running,
    /// `limit` at most. How many are left. A connection whose request is
    /// still on its way has a moment to send it.
    pub async fn close_store(&self, limit: std::time::Duration) -> usize {
        let until = std::time::Instant::now() + limit;
        let moment = std::time::Instant::now() + limit.min(std::time::Duration::from_millis(500));
        while self.api.load(Ordering::SeqCst) > self.api_store.load(Ordering::SeqCst) && std::time::Instant::now() < moment {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        self.store_closing.store(true, Ordering::SeqCst);
        loop {
            let left = self.api_store.load(Ordering::SeqCst);
            if left == 0 || std::time::Instant::now() >= until {
                return left;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    /// The store is open here again.
    pub fn reopen_store(&self) {
        self.store_closing.store(false, Ordering::SeqCst);
    }

    /// One forwarded connection to `shard` (`None`: the map no longer names
    /// its target's).
    pub fn forwarded_connection(&self, shard: Option<u32>) -> Counted {
        let count = lock(&self.forwarded).entry(shard).or_default().clone();
        Counted::on(&count)
    }

    /// The forwarded connections open to `shard`.
    pub fn forwarded_to(&self, shard: u32) -> usize {
        lock(&self.forwarded).get(&Some(shard)).map_or(0, |n| n.load(Ordering::SeqCst))
    }

    /// Every forwarded connection.
    pub fn forwarded(&self) -> usize {
        lock(&self.forwarded).values().map(|n| n.load(Ordering::SeqCst)).sum()
    }

    /// Native connections that have not logged in, or whose last answer is
    /// still being written.
    pub fn native_unfinished(&self) -> usize {
        let open: usize = lock(&self.native).iter().map(|s| s.active_connections()).sum();
        open.saturating_sub(self.native_sessions.load(Ordering::SeqCst))
    }

    /// Native sessions, Redis connections and API requests under way.
    pub fn others(&self) -> usize {
        self.native_sessions.load(Ordering::SeqCst) + self.kv.load(Ordering::SeqCst) + self.api.load(Ordering::SeqCst)
    }

    /// The process that handed over to this one, followed to its end.
    #[cfg(unix)]
    pub fn follows(&self, old: Arc<crate::handover::Follow>) {
        *lock(&self.old) = Some(old);
    }

    /// The process that handed over to this one while it still lives:
    /// `Some(its id, where the system tells it)`. It may have sessions
    /// anywhere, and cannot be asked.
    pub fn old_process(&self) -> Option<Option<u32>> {
        #[cfg(unix)]
        {
            let mut old = lock(&self.old);
            if old.as_ref().is_some_and(|o| o.ended()) {
                *old = None;
            }
            old.as_ref().map(|o| o.pid())
        }
        #[cfg(not(unix))]
        None
    }
}

/// [`Drain::uncut`].
pub struct Uncut<'a, F> {
    drain: &'a Drain,
    id: Option<u64>,
    serving: F,
}

impl<F: Future + Unpin> Future for Uncut<'_, F> {
    type Output = Option<F::Output>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let me = &mut *self;
        if me.id.is_none() {
            // A task's waker is one for its whole life, so once is enough.
            let mut all = lock(&me.drain.wakers);
            let id = all.next;
            all.next += 1;
            all.of.insert(id, cx.waker().clone());
            me.id = Some(id);
        }
        // Entered above before this is read: `go` marks first, then wakes
        // whoever is entered.
        if me.drain.is_cut() {
            return Poll::Ready(None);
        }
        Pin::new(&mut me.serving).poll(cx).map(Some)
    }
}

impl<F> Drop for Uncut<'_, F> {
    fn drop(&mut self) {
        if let Some(id) = self.id {
            lock(&self.drain.wakers).of.remove(&id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn a_cut_ends_what_waits_and_what_starts_later() {
        let drain = Arc::new(Drain::default());
        let d = drain.clone();
        let waits = tokio::spawn(async move { d.uncut(Box::pin(std::future::pending::<()>())).await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        drain.go(Stage::Draining);
        assert!(!waits.is_finished(), "a drain cuts nothing");
        drain.go(Stage::Cut);
        assert_eq!(tokio::time::timeout(Duration::from_secs(5), waits).await.unwrap().unwrap(), None);
        assert_eq!(drain.uncut(Box::pin(async { 1 })).await, None);
        assert!(lock(&drain.wakers).of.is_empty());
    }

    #[tokio::test]
    async fn stages_only_go_forward() {
        let drain = Drain::default();
        drain.go(Stage::Draining);
        drain.go(Stage::Closed);
        assert_eq!(drain.stage(), Stage::Draining);
        tokio::time::timeout(Duration::from_secs(5), drain.reached(Stage::Closed)).await.expect("passed already");
        assert!(tokio::time::timeout(Duration::from_millis(50), drain.reached(Stage::Cut)).await.is_err());
    }

    #[tokio::test]
    async fn the_store_closes_after_its_requests() {
        let drain = Arc::new(Drain::default());
        let running = drain.store_request().unwrap();
        assert_eq!(drain.close_store(Duration::from_millis(50)).await, 1);
        assert!(drain.store_request().is_none(), "none starts");
        drop(running);
        assert_eq!(drain.close_store(Duration::from_secs(5)).await, 0);
        drain.reopen_store();
        assert!(drain.store_request().is_some());
    }

    #[test]
    fn forwarded_connections_count_by_shard() {
        let drain = Drain::default();
        let (a, _b, _c) = (drain.forwarded_connection(Some(1)), drain.forwarded_connection(Some(2)), drain.forwarded_connection(None));
        assert_eq!((drain.forwarded_to(1), drain.forwarded()), (1, 3));
        drop(a);
        assert_eq!((drain.forwarded_to(1), drain.forwarded()), (0, 2));
    }
}
