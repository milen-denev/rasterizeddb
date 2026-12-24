//! The rows an `UPDATE` of a partition key takes to another partition, held
//! there to what the `UPDATE` was. A `BEFORE INSERT` trigger of that partition
//! may change a row after its `UPDATE` was asked: PostgreSQL asks the `UPDATE`
//! policies and the views' check options of the row the trigger leaves.

use super::*;
use crate::core::rql::policies::{self, RowChecks};
use crate::core::rql::view_targets::ViewCheck;
use super::trigger_exec::Failure;

/// What the `UPDATE` of the partitions was held to, noted as they are written,
/// for the `INSERT` that takes their rows on.
pub(super) struct Moved {
    held: std::sync::OnceLock<Held>,
    /// Whether the `UPDATE` returns its rows, which it does before they move.
    returns: bool,
    /// What it returns is for the engine alone, which only counts the rows.
    unseen: bool,
}

struct Held {
    /// The partition whose name the condition's columns go by.
    table: String,
    held_by: Vec<String>,
    new: String,
    views: Vec<ViewCheck>,
}

impl Moved {
    /// For the rows `update`, the statement of one partition, moves; `given`
    /// is what the statement it is of was run with.
    pub(super) fn by(update: &str, given: Option<&Moved>) -> Self {
        let unseen = given.is_some_and(|given| given.unseen);
        let returns = !unseen && crate::core::rql::join::find_keyword(update, "RETURNING", 0).is_some();
        Self { held: Default::default(), returns, unseen }
    }

    /// For an `UPDATE` whose returned rows no client is given.
    pub(super) fn unseen() -> Self {
        Self { held: Default::default(), returns: false, unseen: true }
    }

    /// Notes what `stmt`, the `UPDATE` of one partition, is held to in
    /// `checks`; or puts it into them where `stmt` is the `INSERT` of the rows
    /// that move into a partition whose triggers fire for it. Without one they
    /// are as they were when they were asked. Refused where a trigger may
    /// change a row that has been returned already.
    pub(super) async fn hold(
        &self,
        database: &Arc<Database>,
        state: &SessionState,
        stmt: &str,
        checks: &mut Vec<RowChecks>,
    ) -> Result<(), Failure> {
        let Some((write, table)) = policies::write_of(stmt, None) else { return Ok(()) };
        let is = |verb: &str| crate::core::sql_scan::starts_with_keyword(write.trim_start(), verb);
        if is("UPDATE") {
            if let Some(check) = checks.iter().find(|check| check.part.is_none()) {
                // (Held to the same whichever partition it is.)
                let _ = self.held.set(Held { table: check.table.clone(), held_by: check.held_by.clone(), new: check.new.clone(), views: check.views.clone() });
            }
            return Ok(());
        }
        let held = self.held.get().filter(|_| !checks.iter().any(|check| check.part.is_none()));
        if !is("INSERT") || held.is_none() && !self.returns {
            return Ok(());
        }
        let Some(firing) = trigger_exec::firing(database, state, stmt).await else { return Ok(()) };
        // (An INSERT that still names the parent has no row to put anywhere.)
        if self.returns && firing.changes_new_rows() && !database.declared_partitions.contains(&table) {
            let message = format!(
                "RETURNING is not supported for an UPDATE that moves a row to the partition \"{table}\", whose BEFORE INSERT \
                 trigger may change it: read the row with a SELECT afterwards"
            );
            return Err(("0A000".to_string(), message));
        }
        let Some(held) = held else { return Ok(()) };
        let new = policies::requalified(held.new.clone(), &held.table, &crate::core::rql::views::quote_ident(&table));
        checks.push(RowChecks {
            part: None,
            table,
            held_by: held.held_by.clone(),
            new,
            conflict: None,
            views: held.views.clone(),
            shown: Vec::new(),
            rows: None,
        });
        Ok(())
    }
}
