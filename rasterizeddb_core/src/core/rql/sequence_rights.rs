//! The rights a sequence's functions ask for where they run.
//!
//! A statement's own `nextval('s')` is asked about before it runs
//! (`pgwire::sequence_statements`). A sequence named by what is computed
//! (`nextval(n)`, `nextval(lower('S'))`), or in the text a function or a view
//! puts in, is known only where the value is taken: [`ask`], which the
//! evaluator calls for each, in the scope of the statement
//! (`sequence::session`).
//!
//! It is asked of the session's role. The calls in the body of a `SECURITY
//! DEFINER` function are its owner's: they carry a mark ([`LENT`]) that names
//! the owner to the statement that made it, and that no client can know.

use std::cell::Cell;
use std::collections::HashMap;
use std::hash::{BuildHasher, Hasher};
use std::sync::{Arc as StdArc, Mutex, MutexGuard};

use rclite::Arc;

use crate::core::database::Database;
use crate::core::rql::privileges::{self, AclRow};
use crate::core::rql::{sequence, sequence_catalog};

/// What a mark begins with: after a function's name, or as the last argument
/// of a sequence's function. What follows is [`Asked::lend`]'s.
pub(crate) const LENT: &str = "_lent_by_";

/// Whether `role` may call `func` on sequence `name`, as PostgreSQL has it:
/// `nextval` needs USAGE or UPDATE, `currval` USAGE or SELECT, `setval`
/// UPDATE. A SERIAL or identity column's sequence, which has no ACL of its
/// own here, is its table's: a write to the table lets it advance, a read
/// lets it be read. One neither owned nor a column's is a superuser's alone.
///
/// `table_of` is the table whose column reads `name`, asked for only when the
/// sequence has no owner.
pub(crate) fn allowed(rows: &[AclRow], role: &str, func: &str, name: &str, table_of: impl FnOnce() -> Option<String>) -> bool {
    if privileges::owner_of(rows, name).is_some() {
        let needs: &[&str] = match func {
            "nextval" => &["USAGE", "UPDATE"],
            "currval" => &["USAGE", "SELECT"],
            _ => &["UPDATE"],
        };
        return needs.iter().any(|p| privileges::allows(rows, role, name, p));
    }
    table_of().is_some_and(|table| of_table(rows, role, func, &table))
}

/// [`allowed`] for a sequence that is a column's of `table`.
fn of_table(rows: &[AclRow], role: &str, func: &str, table: &str) -> bool {
    let needs: &[&str] = if func == "currval" { &["SELECT"] } else { &["INSERT", "UPDATE"] };
    needs.iter().any(|p| privileges::allows(rows, role, table, p))
}

/// Whether `role` may be told the value sequence `name` is at, as `currval`
/// and a read of the sequence are asked: USAGE or SELECT on it, or SELECT on
/// the table whose column's it is (`columns`,
/// `sequence_catalog::implicit_sequences`).
pub(crate) fn told(rows: &[AclRow], role: &str, name: &str, columns: &[(String, String, String)]) -> bool {
    let of = columns.iter().find(|(s, _, _)| s == name);
    allowed(rows, role, "currval", name, || of.map(|(_, table, _)| table.clone()))
        // (One `ADD COLUMN … SERIAL` made has the owner its table has.)
        || of.is_some_and(|(_, table, column)| {
            sequence::sequence_name(table, column) == name
                && privileges::owner_of(rows, name) == privileges::owner_of(rows, table)
                && of_table(rows, role, "currval", table)
        })
}

/// Who a statement's sequence calls are asked of.
pub struct Asked {
    database: Arc<Database>,
    role: String,
    /// The session's temporary tables, whose sequences are its own.
    own: Vec<String>,
    held: Mutex<Held>,
}

#[derive(Default)]
struct Held {
    /// The ACL the statement reads; `None` before [`Asked::read`].
    rows: Option<StdArc<Vec<AclRow>>>,
    /// The sequences that have an owner and are a table's column's all the
    /// same (`sequence_statements::table_of_serial`), and the table.
    serials: HashMap<String, String>,
    /// Whose calls the marks made so far are; `None` for one not asked.
    lenders: Vec<Option<String>>,
    /// What the marks of this statement have that no other's do.
    secret: Option<String>,
    answers: HashMap<(&'static str, String, Option<usize>), bool>,
}

impl std::fmt::Debug for Asked {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Asked").field("role", &self.role).finish_non_exhaustive()
    }
}

impl Asked {
    pub(crate) fn of(database: &Arc<Database>, role: &str, own: Vec<String>) -> StdArc<Self> {
        StdArc::new(Self { database: database.clone(), role: role.to_string(), own, held: Mutex::default() })
    }

    pub(crate) fn role(&self) -> &str {
        &self.role
    }

    fn held(&self) -> MutexGuard<'_, Held> {
        self.held.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The rows the calls are judged by from here on.
    pub(crate) fn read(&self, rows: StdArc<Vec<AclRow>>, serials: Vec<(String, String)>) {
        let mut held = self.held();
        held.rows = Some(rows);
        held.serials.extend(serials);
        held.answers.clear();
    }

    /// A mark for the calls of a function that runs as `owner`; `None` for
    /// one that is asked nothing (a superuser's, the engine's own text).
    pub(crate) fn lend(&self, owner: Option<&str>) -> String {
        let mut held = self.held();
        let secret = held
            .secret
            .get_or_insert_with(|| {
                let word = || std::collections::hash_map::RandomState::new().build_hasher().finish();
                format!("{:016x}{:016x}", word(), word())
            })
            .clone();
        let at = match held.lenders.iter().position(|l| l.as_deref() == owner) {
            Some(at) => at,
            None => {
                held.lenders.push(owner.map(str::to_string));
                held.lenders.len() - 1
            }
        };
        format!("{secret}{at:x}")
    }

    /// Whether [`Self::lend`] made `mark`.
    pub(crate) fn lent(&self, mark: &str) -> bool {
        lender_at(&self.held(), mark).is_some()
    }

    fn may(&self, func: &'static str, name: &str, mark: Option<&str>) -> Result<bool, String> {
        let mut held = self.held();
        // (A mark of another statement's is the caller's own call.)
        let lender = mark.and_then(|mark| lender_at(&held, mark));
        let role = match lender {
            Some(at) => match &held.lenders[at] {
                Some(owner) => owner.clone(),
                None => return Ok(true),
            },
            None => self.role.clone(),
        };
        let asked = (func, name.to_string(), lender);
        if let Some(known) = held.answers.get(&asked) {
            return Ok(*known);
        }
        // (A call the statement's text had no word of when they were read.)
        let Some(rows) = held.rows.clone().or_else(|| privileges::cached(&self.database)) else {
            return Err("permission denied: the privileges could not be read".to_string());
        };
        let column_of = || {
            sequence_catalog::implicit_sequences(&self.database)
                .into_iter()
                .find(|(s, _, _)| s == name)
                .map(|(_, table, _)| table)
        };
        let may = allowed(&rows, &role, func, name, column_of)
            || held.serials.get(name).is_some_and(|table| of_table(&rows, &role, func, table))
            || !self.own.is_empty()
                && privileges::owner_of(&rows, name).is_none()
                && column_of().is_some_and(|table| self.own.contains(&table));
        held.answers.insert(asked, may);
        Ok(may)
    }
}

fn lender_at(held: &Held, mark: &str) -> Option<usize> {
    let at = usize::from_str_radix(mark.strip_prefix(held.secret.as_deref()?)?, 16).ok()?;
    (at < held.lenders.len()).then_some(at)
}

thread_local! {
    static STORED: Cell<bool> = const { Cell::new(false) };
}

/// Evaluates a column's stored default with `f`: whoever may write the row
/// takes its values, as a `DEFAULT nextval('s')` gives them.
pub(crate) fn stored<T>(f: impl FnOnce() -> T) -> T {
    struct Before(bool);
    impl Drop for Before {
        fn drop(&mut self) {
            STORED.with(|s| s.set(self.0));
        }
    }
    let _before = Before(STORED.with(|s| s.replace(true)));
    f()
}

/// A column's stored default `expression` as it is written into the statement
/// that takes it: its sequence calls marked as asked nothing ([`stored`]).
pub(crate) fn stored_text(expression: &str) -> String {
    match sequence::session::asked() {
        Some(asked) if crate::core::sql_scan::contains_ignore_ascii_case(expression, b"val") => {
            crate::core::rql::functions::lent_calls(expression, &asked.lend(None), &|_: &str| false)
        }
        _ => expression.to_string(),
    }
}

/// The refusal when who runs the statement may not call `func` on sequence
/// `name`. `mark` is the call's, when it has one ([`LENT`]).
pub(crate) fn ask(func: &'static str, name: &str, mark: Option<&str>) -> Result<(), String> {
    if STORED.with(Cell::get) {
        return Ok(());
    }
    let Some(asked) = sequence::session::asked() else {
        return Ok(());
    };
    match asked.may(func, name, mark)? {
        true => Ok(()),
        false => Err(format!("permission denied for sequence {name}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_sequence_is_asked_about_by_its_own_grants_or_its_tables() {
        let row = |relation: &str, grantee: &str, privilege: &str| AclRow {
            relation: relation.into(),
            grantee: grantee.into(),
            privilege: privilege.into(),
            grantor: String::new(),
            grantable: false,
        };
        let rows = [
            row("s", "ann", privileges::OWNER),
            row("s", "bob", "USAGE"),
            row("t", "ann", privileges::OWNER),
            row("t", "bob", "SELECT"),
        ];
        let may = |role: &str, func: &str, name: &str| allowed(&rows, role, func, name, || (name == "t_id_seq").then(|| "t".to_string()));
        assert!(may("ann", "setval", "s") && may("bob", "nextval", "s") && may("bob", "currval", "s"));
        assert!(!may("bob", "setval", "s") && !may("eve", "nextval", "s"));
        assert!(may("ann", "nextval", "t_id_seq") && may("bob", "currval", "t_id_seq"));
        assert!(!may("bob", "nextval", "t_id_seq") && !may("eve", "currval", "t_id_seq"));
        assert!(!may("ann", "nextval", "nobodys"));
    }
}
