//! A statement's hint for `core::mvcc::ssi`: what its text proves about
//! its reads and writes, checked against what could run beneath it.
//!
//! The text is read by `lock_set::ssi_shape`. The narrowing it offers for
//! the statement's own target (a plain `INSERT` reads nothing, a `WHERE
//! column = constant` touches one key) holds only if nothing else reaches
//! the target under the same statement, so it is dropped when something
//! could: a routine the statement calls, a trigger or a row-security policy
//! in the database, a foreign key of the table onto itself (a cascade then
//! writes other rows of it).

use rclite::Arc;

use crate::core::database::Database;
use crate::core::mvcc::ssi::{Hint, Key, Target};

/// Whether `stmt` is a statement to record: not transaction control, whose
/// own table accesses (a rollback's undo) must never be refused.
pub(super) fn recorded_statement(stmt: &str) -> bool {
    let first = stmt
        .trim_start()
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .find(|w| !w.is_empty())
        .unwrap_or("");
    !["BEGIN", "START", "COMMIT", "END", "ROLLBACK", "ABORT", "SAVEPOINT", "RELEASE", "PREPARE", "SET", "SHOW", "RESET"]
        .iter()
        .any(|w| first.eq_ignore_ascii_case(w))
}

/// The hint of `stmt`, or `None` when its accesses are to be taken from its
/// lock modes alone.
pub(super) fn of(database: &Arc<Database>, stmt: &str) -> Option<Hint> {
    let shape = crate::core::rql::lock_set::ssi_shape(stmt)?;
    // A routine can read and write anything, under this statement's hint.
    if !crate::core::rql::functions::called_routines(database, stmt).is_empty() {
        return None;
    }
    let mut hint = Hint { writes: shape.writes, target: None };
    let Some(table) = shape.target else { return Some(hint) };
    if !shape.insert_only && shape.point.is_none() {
        return Some(hint);
    }
    let nested = database.has_table(crate::core::rql::triggers::TRIGGER_TABLE)
        || database.has_table(crate::core::rql::policies::POLICY_TABLE)
        || database.fk_children(&table).iter().any(|child| child.eq_ignore_ascii_case(&table));
    if nested {
        return Some(hint);
    }
    let point = shape.point.and_then(|(column, literal, negative)| Key::from_literal(&literal, negative).map(|k| (column, k)));
    if !shape.insert_only && point.is_none() {
        return Some(hint);
    }
    hint.target = Some(Target {
        table: crate::core::mvcc::fold_lock_name(&database.lock_key(&table)).into_owned(),
        insert_only: shape.insert_only,
        point,
    });
    Some(hint)
}
