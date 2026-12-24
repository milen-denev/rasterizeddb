//! Notices a statement raises for its client without failing.
//!
//! PostgreSQL tells a client things that are not errors — a `VACUUM FULL` that
//! could not return space, a `BEGIN` inside a block — as `NoticeResponse`
//! messages sent before the statement's `CommandComplete`. The engine had no
//! way to do that: a result was rows, a count or an error, so a condition the
//! client should hear about either became an error (breaking maintenance jobs
//! that expect success) or a log line nobody sees at the production level.
//!
//! The collector is a tokio task-local scoped around one statement by the wire
//! layer ([`collect`]); engine code calls [`push`] from anywhere in that task,
//! and the wire layer sends what was collected ([`drain`]) ahead of the
//! statement's completion. Like the cancel signal, it does not cross
//! `task::spawn`. Outside a scope — the native protocol, a background job —
//! a notice goes to the server log instead, at warn.

use std::cell::RefCell;
use std::future::Future;

/// One notice: PostgreSQL's severity (`WARNING`, `NOTICE`, …), SQLSTATE and
/// message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Notice {
    pub severity: &'static str,
    pub sqlstate: &'static str,
    pub message: String,
}

/// What one statement has collected: its notices, and the counted ones
/// ([`count`]), each said once with how many times it happened.
#[derive(Default)]
struct Collected {
    notices: Vec<Notice>,
    counted: Vec<(String, String, u64)>,
    /// `SET partition_trace = on` for the session running this statement.
    /// Kept across a [`drain`]: it is the session's, not a notice.
    trace_partitions: bool,
    /// `INSERT` routing under `partition_trace`, said once per table per
    /// statement: (table, why, partitions declared, partitions written, rows).
    inserts: Vec<(String, String, usize, std::collections::BTreeSet<u32>, u64)>,
    /// How many [`hold`]s are open: while any is, [`drain`] answers nothing
    /// and the notices wait for the statement that holds them.
    held: u32,
}

/// Keeps the statement's notices until it is dropped ([`hold`]).
pub struct Held(());

impl Drop for Held {
    fn drop(&mut self) {
        let _ = NOTICES.try_with(|n| {
            let mut n = n.borrow_mut();
            n.held = n.held.saturating_sub(1);
        });
    }
}

/// Holds the current statement's notices while the statements it runs
/// inside itself complete: a PL/pgSQL block's `RAISE NOTICE` is the block's,
/// sent when the block is done. Each statement the block ran drained the
/// collector into its own, discarded, output as it completed, so only what
/// was raised after the last of them reached the client.
pub fn hold() -> Held {
    let _ = NOTICES.try_with(|n| n.borrow_mut().held += 1);
    Held(())
}

/// How many notices the statement has kept so far, for [`forget_since`].
pub(crate) fn kept() -> usize {
    NOTICES.try_with(|n| n.borrow().notices.len()).unwrap_or(0)
}

/// Forgets each `NOTICE` said since [`kept`] answered `from`; a `WARNING`
/// stays. What a parent's statement says of each partition it says of the
/// parent once, as PostgreSQL does.
pub(crate) fn forget_since(from: usize) {
    let _ = NOTICES.try_with(|n| {
        let mut at = 0;
        n.borrow_mut().notices.retain(|notice| {
            at += 1;
            at <= from || notice.severity != "NOTICE"
        });
    });
}

/// [`push`] of PostgreSQL's `…, skipping`, which nobody has to read where no
/// client asked: a member that applies an entry, an embedded migration.
pub(crate) fn skipped(sqlstate: &'static str, message: std::fmt::Arguments<'_>) {
    let listens = NOTICES.try_with(|_| ()).is_ok()
        || crate::core::cancel::STATEMENT_CANCEL.try_with(|c| c.keeps_notices()).unwrap_or(false);
    if listens {
        push("NOTICE", sqlstate, format!("{message}, skipping"));
    }
}

tokio::task_local! {
    static NOTICES: RefCell<Collected>;
}

/// Runs `fut` with a fresh notice collector.
///
/// Not an `async fn`, so `fut` is stored once rather than once as an
/// argument and again where it is awaited: this wraps every statement, and
/// its future is copied whole each time it moves.
pub fn collect<F: Future>(fut: F) -> impl Future<Output = F::Output> {
    NOTICES.scope(RefCell::new(Collected::default()), fut)
}

/// [`collect`], with the session's `partition_trace` setting: the routing
/// layer says where each statement's rows were looked for ([`trace`]).
pub fn collect_with<F: Future>(trace_partitions: bool, fut: F) -> impl Future<Output = F::Output> {
    NOTICES.scope(RefCell::new(Collected { trace_partitions, ..Collected::default() }), fut)
}

/// Whether this statement's session asked for `partition_trace`.
pub fn tracing_partitions() -> bool {
    NOTICES.try_with(|n| n.borrow().trace_partitions).unwrap_or(false)
}

/// A `partition_trace` NOTICE, when the session asked for them.
pub fn trace(message: impl FnOnce() -> String) {
    if tracing_partitions() {
        push("NOTICE", "00000", format!("partition_trace: {}", message()));
    }
}

/// One row an `INSERT` routed to partition `pid` of `table`, under
/// `partition_trace`; said once per table when the statement's notices are
/// drained, as one line rather than one per row.
pub fn trace_insert(table: &str, why: impl FnOnce() -> String, declared: usize, pid: u32) {
    let _ = NOTICES.try_with(|n| {
        let mut n = n.borrow_mut();
        if !n.trace_partitions {
            return;
        }
        match n.inserts.iter_mut().find(|(t, ..)| t == table) {
            Some(entry) => {
                entry.3.insert(pid);
                entry.4 += 1;
            }
            None => n.inserts.push((table.to_string(), why(), declared, [pid].into(), 1)),
        }
    });
}

/// Raises a notice for the current statement's client. Returns whether a
/// client will receive it; when not, it is logged.
///
/// Outside a scope of [`collect`], a statement whose signal keeps notices
/// (`cancel::StatementCancel::collecting_notices`: a native statement whose
/// client asked for them) keeps it there.
pub fn push(severity: &'static str, sqlstate: &'static str, message: impl Into<String>) -> bool {
    let message = message.into();
    let message = crate::core::rql::temp_views::as_shown(&message).unwrap_or(message);
    let mut message = Some(message);
    let collected = NOTICES
        .try_with(|n| {
            n.borrow_mut().notices.push(Notice {
                severity,
                sqlstate,
                message: message.take().expect("taken once"),
            })
        })
        .is_ok();
    if collected {
        return true;
    }
    let mut notice = Some(Notice {
        severity,
        sqlstate,
        message: message.take().unwrap_or_default(),
    });
    let kept = crate::core::cancel::STATEMENT_CANCEL
        .try_with(|c| match c.keep_notice(notice.take().expect("taken once")) {
            Ok(()) => true,
            Err(back) => {
                notice = Some(back);
                false
            }
        })
        .unwrap_or(false);
    if kept {
        return true;
    }
    if let Some(n) = notice {
        log::warn!("{} {}: {}", n.severity, n.sqlstate, n.message);
    }
    false
}

/// Records one occurrence of something said once per statement: a WARNING
/// (01000) `message`, followed by how many times `key` was counted, sent
/// with the statement's other notices and logged once, at warn. A check that
/// left rows unjudged said so per row in the log, naming nothing.
///
/// Outside a statement's scope it is logged at most once a minute per key.
pub fn count(key: &str, message: impl FnOnce() -> String) {
    let mut message = Some(message);
    let counted = NOTICES
        .try_with(|n| {
            let mut n = n.borrow_mut();
            match n.counted.iter_mut().find(|(k, _, _)| k == key) {
                Some(entry) => entry.2 += 1,
                None => n.counted.push((key.to_string(), (message.take().expect("taken once"))(), 1)),
            }
        })
        .is_ok();
    if !counted {
        static LAST: std::sync::Mutex<Vec<(String, std::time::Instant)>> = std::sync::Mutex::new(Vec::new());
        let mut last = LAST.lock().unwrap_or_else(|e| e.into_inner());
        let now = std::time::Instant::now();
        match last.iter_mut().find(|(k, _)| k == key) {
            Some((_, at)) if now.duration_since(*at) < std::time::Duration::from_secs(60) => return,
            Some((_, at)) => *at = now,
            None => {
                if last.len() >= 1024 {
                    last.clear();
                }
                last.push((key.to_string(), now));
            }
        }
        log::warn!("{} (further occurrences within a minute are not logged)", (message.take().expect("taken once"))());
    }
}

/// Takes every notice collected so far in this task, the counted ones last.
pub fn drain() -> Vec<Notice> {
    if NOTICES.try_with(|n| n.borrow().held > 0).unwrap_or(false) {
        return Vec::new();
    }
    let collected = NOTICES
        .try_with(|n| {
            let mut n = n.borrow_mut();
            let trace_partitions = n.trace_partitions;
            let taken = std::mem::take(&mut *n);
            n.trace_partitions = trace_partitions;
            taken
        })
        .unwrap_or_default();
    let mut out = collected.notices;
    for (table, why, declared, written, rows) in collected.inserts {
        out.push(Notice {
            severity: "NOTICE",
            sqlstate: "00000",
            message: format!(
                "partition_trace: \"{table}\": INSERT of {rows} {} into {} of {declared} partitions ({why})",
                if rows == 1 { "row" } else { "rows" },
                written.len()
            ),
        });
    }
    for (_, message, n) in collected.counted {
        let message = format!("{message} ({n} {})", if n == 1 { "row" } else { "rows" });
        log::warn!("{message}");
        out.push(Notice { severity: "WARNING", sqlstate: "01000", message });
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn notices_belong_to_their_scope() {
        assert!(!push("WARNING", "01000", "outside"), "no scope, no client");
        let drained = collect(async {
            assert!(push("WARNING", "01000", "first"));
            assert!(push("NOTICE", "00000", "second"));
            drain()
        })
        .await;
        assert_eq!(drained.len(), 2);
        assert_eq!(drained[0].message, "first");
        assert_eq!(drained[1].severity, "NOTICE");
        assert!(drain().is_empty());
    }

    #[tokio::test]
    async fn a_partitions_notice_is_forgotten() {
        let drained = collect(async {
            skipped("42701", format_args!("first"));
            let from = kept();
            skipped("42701", format_args!("second"));
            push("WARNING", "01000", "third");
            forget_since(from);
            drain()
        })
        .await;
        let messages: Vec<&str> = drained.iter().map(|n| n.message.as_str()).collect();
        assert_eq!(messages, ["first, skipping", "third"]);
    }

    #[tokio::test]
    async fn a_counted_notice_is_said_once_with_its_count() {
        let drained = collect(async {
            for _ in 0..3 {
                count("t/c", || "check c was not judged".to_string());
            }
            count("t/d", || "check d was not judged".to_string());
            drain()
        })
        .await;
        let messages: Vec<&str> = drained.iter().map(|n| n.message.as_str()).collect();
        assert_eq!(messages, ["check c was not judged (3 rows)", "check d was not judged (1 row)"]);
    }
}
