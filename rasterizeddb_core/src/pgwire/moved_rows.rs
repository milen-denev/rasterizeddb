//! The rows an `UPDATE` of a partition key takes to another partition, held
//! there to what the `UPDATE` was. A `BEFORE INSERT` trigger of that partition
//! may change a row after its `UPDATE` was asked: PostgreSQL asks the `UPDATE`
//! policies and the views' check options of the row the trigger leaves.

use super::*;
use crate::core::rql::policies::{self, RowChecks};
use crate::core::rql::view_targets::ViewCheck;

/// What the `UPDATE` of the partitions was held to, noted as they are written,
/// for the `INSERT` that takes their rows on.
#[derive(Default)]
pub(super) struct Moved(std::sync::OnceLock<Held>);

struct Held {
    /// The partition whose name the condition's columns go by.
    table: String,
    new: String,
    views: Vec<ViewCheck>,
}

impl Moved {
    /// Notes what `stmt`, the `UPDATE` of one partition, is held to in
    /// `checks`; or puts it into them where `stmt` is the `INSERT` of the rows
    /// that move into a partition whose triggers fire for it. Without one they
    /// are as they were when they were asked.
    pub(super) async fn hold(&self, database: &Arc<Database>, state: &SessionState, stmt: &str, checks: &mut Vec<RowChecks>) {
        let Some((write, table)) = policies::write_of(stmt, None) else { return };
        let is = |verb: &str| crate::core::sql_scan::starts_with_keyword(write.trim_start(), verb);
        if is("UPDATE") {
            if let Some(check) = checks.iter().find(|check| check.part.is_none()) {
                // (Held to the same whichever partition it is.)
                let _ = self.0.set(Held { table: check.table.clone(), new: check.new.clone(), views: check.views.clone() });
            }
            return;
        }
        let Some(held) = self.0.get().filter(|_| is("INSERT") && !checks.iter().any(|check| check.part.is_none())) else { return };
        if trigger_exec::firing(database, state, stmt).await.is_none() {
            return;
        }
        let new = policies::requalified(held.new.clone(), &held.table, &crate::core::rql::views::quote_ident(&table));
        checks.push(RowChecks { part: None, table, new, conflict: None, views: held.views.clone(), shown: Vec::new(), rows: None });
    }
}
