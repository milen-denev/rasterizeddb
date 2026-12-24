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
//! must fail whole ([`apart`]). But where the statement gives one row for
//! each row of a `WITH` item or a derived table, the rows before one that
//! fails in there are its rows before the error too ([`stored`]).

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

#[derive(Default)]
struct Watch {
    error: Mutex<Option<String>>,
    /// The scan under way gives the rows before one that fails ([`scans`]).
    scans: AtomicBool,
    /// The error the rows of a relation the statement reads end at: met once
    /// those before it are read, after any `error` at one of them.
    after: Mutex<Option<String>>,
    /// The text of the watched statement, until the pass that builds its
    /// relations has it ([`own`]).
    own: Mutex<Option<String>>,
    /// The next read whose rows are held is this watch's ([`own_rows`]).
    rows: AtomicBool,
}

impl Watch {
    fn late(&self) -> Option<String> {
        let take = |of: &Mutex<Option<String>>| of.lock().unwrap_or_else(PoisonError::into_inner).take();
        take(&self.error).or_else(|| take(&self.after))
    }
}

/// The watch in scope.
fn watch() -> Option<Kept> {
    KEPT.try_with(Clone::clone).ok().flatten()
}

/// Names the watched statement by the text the next pass over it is given: a
/// pass over another one, run on the way, is not told that it is watched.
pub(crate) fn own(sql: &str) {
    if let Some(watch) = watch() {
        *watch.own.lock().unwrap_or_else(PoisonError::into_inner) = Some(sql.to_string());
    }
}

/// Whether `sql` was named by [`own`]; once.
pub(crate) fn take_own(sql: &str) -> bool {
    watch().is_some_and(|watch| {
        let mut own = watch.own.lock().unwrap_or_else(PoisonError::into_inner);
        own.take_if(|named| named == sql).is_some()
    })
}

/// Says that the next read whose rows are held (`row_pieces::FiledRows`) may
/// end at a row that fails.
pub(crate) fn own_rows() {
    if let Some(watch) = watch() {
        watch.rows.store(true, Ordering::Relaxed);
    }
}

/// Whether the read about to run is the one [`own_rows`] meant.
pub(crate) fn take_own_rows() -> bool {
    watch().is_some_and(|watch| watch.rows.swap(false, Ordering::Relaxed))
}

/// Runs `fut`, which stores the rows of `sql` for the watched statement to
/// give one by one: an error they end at is that statement's, after them.
pub(crate) async fn stored<T, F>(sql: &str, fut: F) -> Result<T, String>
where
    F: Future<Output = Result<T, String>>,
{
    let kept: Kept = Arc::default();
    *kept.own.lock().unwrap_or_else(PoisonError::into_inner) = Some(sql.to_string());
    let out = KEPT.scope(Some(kept.clone()), fut).await;
    if out.is_ok()
        && let Some(error) = kept.late()
        && let Some(outer) = watch()
    {
        *outer.after.lock().unwrap_or_else(PoisonError::into_inner) = Some(error);
    }
    out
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
    let late = kept.late();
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

    /// The first error by the order of the rows is the statement's: its own at
    /// a row that was stored, then that of the row after those.
    #[tokio::test]
    async fn an_error_of_stored_rows_comes_after_them() {
        let store = |at_a_row: bool| async move {
            own("SELECT q FROM s");
            assert!(!take_own("SELECT 1"));
            assert!(take_own("SELECT q FROM s") && !take_own("SELECT q FROM s"));
            let rows = stored("SELECT 10 / v FROM t", async {
                assert!(take_own("SELECT 10 / v FROM t") && !take_own_rows());
                own_rows();
                assert!(take_own_rows() && !take_own_rows());
                assert!(keep("division by zero"));
                Ok::<i32, String>(2)
            })
            .await;
            assert_eq!(rows, Ok(2));
            assert!(!met());
            if at_a_row {
                assert!(keep("integer out of range"));
            }
        };
        assert_eq!(watching(store(false)).await.1.as_deref(), Some("division by zero"));
        assert_eq!(watching(store(true)).await.1.as_deref(), Some("integer out of range"));
        let failed = watching(stored("SELECT 1", async { Err::<i32, String>("no".to_string()) })).await;
        assert_eq!(failed, (Err("no".to_string()), None));
    }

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
