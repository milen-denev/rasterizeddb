//! Per-statement shard traffic, for an [`crate::hooks::Observer`]: a session
//! that is observed runs each statement with a [`Meter`] in scope, and every
//! call to a shard ([`crate::core::Link::call`]) adds to it, the parts a
//! fan-out runs on tasks of their own included ([`carry`]).
//!
//! A shard call with no meter in scope (the gateway's own: Hello and the
//! compression handshake, map fetches, the LISTEN poller, the deadlock
//! detector, the pool's sweep, the configuration API's statements) is added
//! to one process-wide count instead ([`take_unmetered`]), which a traffic
//! ledger books under the database `(gateway)`.

use std::cell::Cell;
use std::future::Future;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Default, Debug)]
pub struct Meter {
    pub calls: Cell<u32>,
    pub out_plain: Cell<u64>,
    pub out_wire: Cell<u64>,
    pub in_plain: Cell<u64>,
    pub in_wire: Cell<u64>,
}

/// Shard bytes, summed: a meter's, or the unmetered count's.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Traffic {
    pub calls: u64,
    /// Statements these bytes belong to (0 for traffic between them, such
    /// as COPY data or a session's close).
    pub statements: u64,
    pub out_plain: u64,
    pub out_wire: u64,
    pub in_plain: u64,
    pub in_wire: u64,
}

impl Traffic {
    pub fn is_empty(&self) -> bool {
        self.calls == 0 && self.out_wire == 0 && self.in_wire == 0 && self.out_plain == 0 && self.in_plain == 0
    }
}

impl Meter {
    /// What this meter holds, as `statements` statements' traffic.
    pub fn traffic(&self, statements: u64) -> Traffic {
        Traffic {
            calls: self.calls.get() as u64,
            statements,
            out_plain: self.out_plain.get(),
            out_wire: self.out_wire.get(),
            in_plain: self.in_plain.get(),
            in_wire: self.in_wire.get(),
        }
    }
}

/// calls, out_plain, out_wire, in_plain, in_wire.
static UNMETERED: [AtomicU64; 5] = [AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0)];

/// One shard call's bytes that belong to no statement (module docs).
pub fn record_unmetered(out_plain: usize, out_wire: usize, in_plain: usize, in_wire: usize) {
    UNMETERED[0].fetch_add(1, Ordering::Relaxed);
    UNMETERED[1].fetch_add(out_plain as u64, Ordering::Relaxed);
    UNMETERED[2].fetch_add(out_wire as u64, Ordering::Relaxed);
    UNMETERED[3].fetch_add(in_plain as u64, Ordering::Relaxed);
    UNMETERED[4].fetch_add(in_wire as u64, Ordering::Relaxed);
}

/// The unmetered count since the last take, and zero in its place: each
/// byte is taken exactly once.
pub fn take_unmetered() -> Traffic {
    let t = |i: usize| UNMETERED[i].swap(0, Ordering::Relaxed);
    Traffic { calls: t(0), statements: 0, out_plain: t(1), out_wire: t(2), in_plain: t(3), in_wire: t(4) }
}

tokio::task_local! {
    static METER: Rc<Meter>;
}

/// One shard call's bytes, added to the statement's meter if one is in
/// scope, else to the unmetered count.
pub fn record(out_plain: usize, out_wire: usize, in_plain: usize, in_wire: usize) {
    let metered = METER.try_with(|m| {
        m.calls.set(m.calls.get() + 1);
        m.out_plain.set(m.out_plain.get() + out_plain as u64);
        m.out_wire.set(m.out_wire.get() + out_wire as u64);
        m.in_plain.set(m.in_plain.get() + in_plain as u64);
        m.in_wire.set(m.in_wire.get() + in_wire as u64);
    });
    if metered.is_err() {
        record_unmetered(out_plain, out_wire, in_plain, in_wire);
    }
}

/// Runs `f` with `meter` in scope.
pub async fn scoped<F: Future>(meter: Rc<Meter>, f: F) -> F::Output {
    METER.scope(meter, f).await
}

/// `f` with the current meter (if any) carried into it: for a future handed
/// to `spawn_local`, which starts without the spawner's task-locals.
pub fn carry<F: Future>(f: F) -> impl Future<Output = F::Output> {
    let meter = METER.try_with(|m| m.clone()).ok();
    async move {
        match meter {
            Some(m) => METER.scope(m, f).await,
            None => f.await,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_call_outside_a_statement_is_unmetered() {
        let m = Rc::new(Meter::default());
        scoped(m.clone(), async { record(1, 2, 3, 4) }).await;
        assert_eq!(m.traffic(1), Traffic { calls: 1, statements: 1, out_plain: 1, out_wire: 2, in_plain: 3, in_wire: 4 });
        // Other tests of this process may add to the count too: at least.
        record(1000, 1000, 5000, 5000);
        record_unmetered(1, 1, 7, 7);
        let t = take_unmetered();
        assert!(t.calls >= 2 && t.in_wire >= 5007 && t.out_plain >= 1001, "{t:?}");
        assert_eq!(t.statements, 0);
    }
}
