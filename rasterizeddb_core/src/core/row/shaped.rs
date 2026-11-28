//! What a statement does to each row of a plain table's read after the scan
//! when that is only typing its NULLs and dropping the columns the client
//! did not ask for, handed to the scan so the rows leave it that way.
//!
//! A nullable column's cell does not say it is NULL: a companion column
//! holds that, fetched after the selected ones, and the executor retyped
//! each row from its companions and cut them off again
//! (`row::extend_retyped`), a pass over every cell of every row. The scan
//! writes each row from the file's bytes (`RowPointer::try_serialize_into`)
//! and can read the companion there and leave the trimmed columns unwritten.
//!
//! A shape is in scope for one read of one table: the executor puts it
//! around its call for a plain table's rows, the table arms it for its own
//! scan and answers [`RowShape::applied`] once every row it returns is
//! shaped, by the scan or, for the paths that do not shape as they go (an
//! ordered read, a cached one), by one pass before it returns. A statement
//! whose table did not say so shapes the rows itself, as before.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use smallvec::SmallVec;

/// See the module docs.
#[derive(Debug)]
pub struct RowShape {
    /// The table it is for (`TableSchema::name`) and the clause of the read.
    pub table: Arc<str>,
    pub where_clause: Arc<str>,
    /// How many columns the read's requested fetch lists.
    pub columns: usize,
    /// Per output column, the position of the cell holding its NULL flag.
    pub null_flags: SmallVec<[Option<usize>; 16]>,
    /// How many leading cells the client is owed.
    pub visible: usize,
    /// Cut to `visible` whatever the row holds (`row::extend_retyped`).
    pub always_trim: bool,
    /// The table's scan is the one under way.
    armed: AtomicBool,
    /// The scan under way wrote every row shaped.
    by_scan: AtomicBool,
    /// Every row the table returned is shaped.
    applied: AtomicBool,
}

impl RowShape {
    pub fn new(
        table: Arc<str>,
        where_clause: Arc<str>,
        columns: usize,
        null_flags: SmallVec<[Option<usize>; 16]>,
        visible: usize,
        always_trim: bool,
    ) -> Self {
        Self {
            table,
            where_clause,
            columns,
            null_flags,
            visible,
            always_trim,
            armed: AtomicBool::new(false),
            by_scan: AtomicBool::new(false),
            applied: AtomicBool::new(false),
        }
    }

    /// Whether the rows the read returned are shaped already.
    pub fn applied(&self) -> bool {
        self.applied.load(Ordering::Relaxed)
    }

    pub(crate) fn set_applied(&self) {
        self.applied.store(true, Ordering::Relaxed);
    }

    pub(crate) fn arm(&self, on: bool) {
        self.armed.store(on, Ordering::Relaxed);
    }

    /// A scan starts: nothing it has not written itself counts.
    pub(crate) fn scan_starts(&self) {
        self.by_scan.store(false, Ordering::Relaxed);
    }

    pub(crate) fn scan_shaped(&self) {
        self.by_scan.store(true, Ordering::Relaxed);
    }

    pub(crate) fn shaped_by_scan(&self) -> bool {
        self.by_scan.load(Ordering::Relaxed)
    }

    /// How many of a row's `cells` cells are written.
    #[inline(always)]
    pub fn kept(&self, cells: usize) -> usize {
        if self.always_trim || (cells > self.visible && self.visible > 0) { self.visible.min(cells) } else { cells }
    }
}

tokio::task_local! {
    static SHAPE: Option<Arc<RowShape>>;
}

/// Runs `fut` with `shape` in scope (`None` hides one further out). Not an
/// `async fn`, so `fut` is stored once, and one type whether or not there is
/// a shape, so the caller's future holds one scan and not two.
pub fn scope<F: Future>(shape: Option<Arc<RowShape>>, fut: F) -> impl Future<Output = F::Output> {
    SHAPE.scope(shape, fut)
}

/// The shape in scope if it is for this read: this table, this clause, a
/// requested fetch of this many columns.
pub(crate) fn current_for(table: &str, where_clause: &str, columns: usize) -> Option<Arc<RowShape>> {
    SHAPE
        .try_with(|s| {
            s.as_ref()
                .filter(|s| *s.table == *table && *s.where_clause == *where_clause && s.columns == columns)
                .cloned()
        })
        .ok()
        .flatten()
}

/// The shape whose table's scan is under way, for that scan.
pub(crate) fn armed(columns: usize) -> Option<Arc<RowShape>> {
    SHAPE
        .try_with(|s| s.as_ref().filter(|s| s.armed.load(Ordering::Relaxed) && s.columns == columns).cloned())
        .ok()
        .flatten()
}

static ON: std::sync::OnceLock<AtomicBool> = std::sync::OnceLock::new();

fn switch() -> &'static AtomicBool {
    ON.get_or_init(|| AtomicBool::new(std::env::var("RDB_SCAN_SHAPES").map_or(true, |v| v != "0")))
}

/// On unless `RDB_SCAN_SHAPES=0` at start (for A/B) or a test turns it off.
pub fn enabled() -> bool {
    switch().load(Ordering::Relaxed)
}

pub fn set_enabled(on: bool) {
    switch().store(on, Ordering::Relaxed);
}

/// Reads whose rows left their table shaped. For tests and diagnostics.
pub static SHAPED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
