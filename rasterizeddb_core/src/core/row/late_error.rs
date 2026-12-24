//! A plain read that fails at a late row, for whoever takes its rows in
//! parts (a cursor, an `Execute` with a row limit).
//!
//! PostgreSQL computes a row when it is asked for, so `SELECT 60 / (6 - id)`
//! gives five rows and fails at the sixth, and a client that stops before it
//! never meets the error. Here the read runs whole first. While its caller
//! watches, a select expression that fails ends the answer at the row before,
//! and the error is kept for the caller to report once those rows are read.
//!
//! Only the statement's own read may do that: one that runs for it (a
//! subquery, a trigger, a function's body) has its rows used, not sent, and
//! must fail whole ([`apart`]).

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

#[derive(Default)]
struct Watch {
    error: Mutex<Option<String>>,
    /// The scan under way gives the rows before one that fails ([`scans`]).
    scans: AtomicBool,
}

type Kept = Arc<Watch>;

tokio::task_local! {
    static KEPT: Option<Kept>;
    /// Set while a relation's rows are gathered in their order ([`in_turn`]).
    static IN_TURN: ();
}

/// Runs a read whose rows are stored, for a statement that is watched to read
/// them again: its scans read in the table's order, or "the rows before" one
/// that fails would be others. An error of its own still fails it whole.
pub(crate) fn in_turn<F: Future>(fut: F) -> impl Future<Output = F::Output> {
    IN_TURN.scope((), fut)
}

/// Runs `fut`; its output, and the error its rows end at, if they do.
pub(crate) async fn watching<F: Future>(fut: F) -> (F::Output, Option<String>) {
    let kept: Kept = Arc::default();
    let out = KEPT.scope(Some(kept.clone()), fut).await;
    let late = kept.error.lock().unwrap_or_else(PoisonError::into_inner).take();
    (out, late)
}

/// Runs a statement for another one: nobody watches it.
pub(crate) fn apart<F: Future>(fut: F) -> impl Future<Output = F::Output> {
    KEPT.scope(None, fut)
}

/// Whether somebody takes the running statement's rows in parts.
pub(crate) fn watched() -> bool {
    KEPT.try_with(Option::is_some).unwrap_or(false)
}

/// Keeps `error` for who watches; `false` when nobody does, or when it is no
/// fault of a row's value (a cancel, a name that does not exist), which is
/// the whole statement's.
pub(crate) fn keep(error: &str) -> bool {
    if !watched() || crate::core::cancel::tripped().is_some() || !crate::pgwire::sqlstate_for(error).starts_with("22") {
        return false;
    }
    KEPT.try_with(|kept| {
        if let Some(kept) = kept {
            *kept.error.lock().unwrap_or_else(PoisonError::into_inner) = Some(error.to_string());
        }
    })
    .is_ok()
}

/// Whether an error was kept: the rows end where it was met.
pub(crate) fn met() -> bool {
    KEPT.try_with(|kept| kept.as_ref().is_some_and(|kept| kept.error.lock().unwrap_or_else(PoisonError::into_inner).is_some()))
        .unwrap_or(false)
}

/// Takes back what was kept: the rows asked for are all before the one that
/// failed.
pub(crate) fn forget() {
    let _ = KEPT.try_with(|kept| {
        if let Some(kept) = kept {
            kept.error.lock().unwrap_or_else(PoisonError::into_inner).take();
        }
    });
}

/// Tells the scans run until this is called with `false` that a row of theirs
/// may fail and that the rows before it are wanted: they read in the table's
/// order, since "before" means nothing to workers side by side.
pub(crate) fn scan_ends_at_an_error(on: bool) {
    let _ = KEPT.try_with(|kept| {
        if let Some(kept) = kept {
            kept.scans.store(on, Ordering::Relaxed);
        }
    });
}

/// Whether the scan that asks was told so ([`scan_ends_at_an_error`]), or its
/// rows are gathered in their order ([`in_turn`]).
pub(crate) fn scans() -> bool {
    IN_TURN.try_with(|()| ()).is_ok()
        || KEPT.try_with(|kept| kept.as_ref().is_some_and(|kept| kept.scans.load(Ordering::Relaxed))).unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn only_the_watched_statements_own_error_is_kept() {
        assert!(!keep("division by zero"));
        let (kept, late) = watching(async { !met() && keep("division by zero") && met() }).await;
        assert!(kept);
        assert_eq!(late.as_deref(), Some("division by zero"));
        let (kept, late) = watching(apart(async { keep("division by zero") })).await;
        assert!(!kept);
        assert_eq!(late, None);
        // A relation gathered in order keeps no error.
        assert!(!scans());
        let (kept, late) = watching(in_turn(apart(async { scans() && !keep("division by zero") }))).await;
        assert!(kept);
        assert_eq!(late, None);
        let (kept, late) = watching(async { keep("57014: canceling statement due to user request") }).await;
        assert!(!kept);
        assert_eq!(late, None);
    }
}
