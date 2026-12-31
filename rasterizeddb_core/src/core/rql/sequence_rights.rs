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
//!
//! A column's stored default is written by another than takes its values, who
//! needs no right to a sequence it names. The role that declares it does
//! ([`Asked::declared`]); a name that is computed is known only when a value
//! is taken, and is asked of who takes it, as PostgreSQL asks.

use std::cell::Cell;
use std::collections::HashMap;
use std::hash::{BuildHasher, Hasher};
use std::sync::{Arc as StdArc, Mutex, MutexGuard};

use rclite::Arc;

use crate::core::database::Database;
use crate::core::rql::privileges::{self, AclRow};
use crate::core::rql::{functions, lock_set, sequence, sequence_catalog};

/// What a mark begins with: after a function's name, or as the last argument
/// of a sequence's function. What follows is [`Asked::lend`]'s.
pub(crate) const LENT: &str = "_lent_by_";

/// Whether `role` may call `func` on sequence `name`, as PostgreSQL has it:
/// `nextval` needs USAGE or UPDATE, `currval` USAGE or SELECT, `setval`
/// UPDATE. A SERIAL or identity column's sequence, which has no owner of its
/// own here, is its table's too: a write to the table lets it advance, and
/// lets `currval` tell what the session took, a read lets it be read. One
/// neither owned nor a column's is a superuser's alone, to use and to grant.
/// `last_value` is asked for the value the sequence is at.
///
/// `tables` are those whose column's `name` is ([`tables_of`]), asked for only
/// when the sequence has no owner: the right on each is needed.
pub(crate) fn allowed(rows: &[AclRow], role: &str, func: &str, name: &str, tables: impl FnOnce() -> Vec<String>) -> bool {
    let needs: &[&str] = match func {
        "nextval" => &["USAGE", "UPDATE"],
        "currval" | "last_value" => &["USAGE", "SELECT"],
        _ => &["UPDATE"],
    };
    if privileges::owner_of(rows, name).is_some() {
        return needs.iter().any(|p| privileges::allows(rows, role, name, p));
    }
    needs.iter().any(|p| privileges::granted(rows, role, name, p))
        || of_tables(rows, role, func, &tables())
}

/// The rows of `rows` that sequence `name` is judged by. A table or a view may
/// have the name of a column's sequence, and its owner and grants are none of
/// the sequence's.
pub(crate) fn rows_of<'a>(database: &Database, rows: &'a [AclRow], name: &str) -> std::borrow::Cow<'a, [AclRow]> {
    let anothers = || database.resolve_key(name).as_deref() == Some(name) || database.views.contains(name);
    if sequence::explicit(database.id, name).is_some() || !anothers() {
        return rows.into();
    }
    rows.iter().filter(|r| r.relation != name).cloned().collect::<Vec<_>>().into()
}

/// The tables whose column's sequence `name` is, of `columns`
/// (`sequence_catalog::implicit_sequences`): by its name, or when it has no
/// such name, every one that reads it. Two may share one
/// (`ord_items.id` and `ord.items_id`), and neither's rights are the other's.
/// By the table's part of the name: a renamed column's keeps the name it had.
pub(crate) fn tables_of(columns: &[(String, String, String)], name: &str) -> Vec<String> {
    let readers: Vec<(&String, bool)> =
        columns.iter().filter(|(s, _, _)| s == name).map(|(_, t, _)| (t, sequence::serial_column_of(t, name).is_some())).collect();
    let named = readers.iter().any(|(_, by_name)| *by_name);
    readers.into_iter().filter(|(_, by_name)| *by_name || !named).map(|(table, _)| table.clone()).collect()
}

fn of_tables(rows: &[AclRow], role: &str, func: &str, tables: &[String]) -> bool {
    !tables.is_empty() && tables.iter().all(|table| of_table(rows, role, func, table))
}

/// [`allowed`] for a sequence that is a column's of `table`.
fn of_table(rows: &[AclRow], role: &str, func: &str, table: &str) -> bool {
    let needs: &[&str] = match func {
        "currval" => &["SELECT", "INSERT", "UPDATE"],
        "last_value" => &["SELECT"],
        _ => &["INSERT", "UPDATE"],
    };
    needs.iter().any(|p| privileges::allows(rows, role, table, p))
}

/// Whether `role` may be told the value sequence `name` is at: USAGE or SELECT on it, or SELECT on
/// the table whose column's it is (`columns`,
/// `sequence_catalog::implicit_sequences`).
pub(crate) fn told(rows: &[AclRow], role: &str, name: &str, columns: &[(String, String, String)]) -> bool {
    allowed(rows, role, "last_value", name, || tables_of(columns, name))
        // (One `ADD COLUMN … SERIAL` made has the owner its table has.)
        || columns.iter().any(|(s, table, column)| {
            s == name
                && sequence::sequence_name(table, column) == name
                && privileges::owner_of(rows, name) == privileges::owner_of(rows, table)
                && of_table(rows, role, "last_value", table)
        })
}

/// Who a statement's sequence calls are asked of.
pub struct Asked {
    database: Arc<Database>,
    role: String,
    /// The session's temporary tables, whose sequences are its own.
    own: Vec<String>,
    /// Whether this is what is around the statements of a body, each of which
    /// has one of its own ([`Asked::around_a_body`]).
    of_a_body: bool,
    held: Mutex<Held>,
}

#[derive(Default)]
struct Held {
    /// The ACL the statement reads; `None` before [`Asked::read`].
    rows: Option<StdArc<Vec<AclRow>>>,
    /// The sequences that have an owner and are a table's column's all the
    /// same (`sequence_statements::table_of_serial`), and the tables whose it is.
    serials: HashMap<String, Vec<String>>,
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
        StdArc::new(Self { database: database.clone(), role: role.to_string(), own, of_a_body: false, held: Mutex::default() })
    }

    /// What is around the statements of a body (a `DO` block's, a routine's,
    /// a trigger's): each asks the same role with marks of its own. A body
    /// may catch the error of one and run the next, which a mark read there
    /// would be good for.
    pub(crate) fn around_a_body(&self) -> StdArc<Self> {
        let (database, role, own) = (self.database.clone(), self.role.clone(), self.own.clone());
        StdArc::new(Self { database, role, own, of_a_body: true, held: Mutex::default() })
    }

    pub(crate) fn is_around_a_body(&self) -> bool {
        self.of_a_body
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
        for (name, table) in serials {
            let tables = held.serials.entry(name).or_default();
            if !tables.contains(&table) {
                tables.push(table);
            }
        }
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

    /// Whether `mark` is for the calls of a function that runs as `role`.
    pub(crate) fn lent_by(&self, mark: &str, role: &str) -> bool {
        let held = self.held();
        lender_at(&held, mark).is_some_and(|at| held.lenders[at].as_deref() == Some(role))
    }

    /// The refusal when `text`, a declaration with its functions written out,
    /// names a sequence in an expression it keeps that the role, or the owner
    /// of the `SECURITY DEFINER` function the call is in, has no right to.
    /// What a query in it calls is asked about where that runs, now; a name
    /// that is not known yet, where the value is taken.
    pub(crate) fn declared(&self, text: &str) -> Result<(), String> {
        let queries = lock_set::query_spans(text);
        let mut seen: Vec<(&'static str, String)> = Vec::new();
        for (span, func, written, mark) in functions::sequence_calls(text) {
            let literal = sequence_catalog::literal_name(&written);
            if queries.iter().any(|q| q.start <= span.start && span.end <= q.end) {
                seen.extend(literal.map(|name| (func, name)));
                continue;
            }
            if let Some(name) = literal.or_else(|| declared_name(&written)) {
                self.held_to(func, &name, mark.as_deref())?;
                seen.push((func, name));
            }
        }
        for (func, name) in sequence_catalog::calls_in(text) {
            if !seen.iter().any(|(f, n)| *f == func && *n == name) {
                self.held_to(func, &name, None)?;
            }
        }
        Ok(())
    }

    /// `text`, a declaration, as it is kept: the marks of this statement mean
    /// nothing in a later one, and no earlier release reads them. Those in
    /// its queries, which run now, stay.
    pub(crate) fn as_kept(&self, text: &str) -> String {
        functions::unlent_calls(text, &|mark: &str| self.lent(mark), &lock_set::query_spans(text))
    }

    /// The refusal when a call is of a sequence that who it is asked of has
    /// no right to.
    fn held_to(&self, func: &'static str, name: &str, mark: Option<&str>) -> Result<(), String> {
        match self.may(func, name, mark)? {
            true => Ok(()),
            false => Err(format!("permission denied for sequence {name}")),
        }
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
        let tables = || tables_of(&sequence_catalog::implicit_sequences(&self.database), name);
        let its_own = |tables: Vec<String>| !tables.is_empty() && tables.iter().all(|table| self.own.contains(table));
        let may = allowed(&rows_of(&self.database, &rows, name), &role, func, name, tables)
            || held.serials.get(name).is_some_and(|tables| of_tables(&rows, &role, func, tables))
            || !self.own.is_empty() && privileges::owner_of(&rows, name).is_none() && its_own(tables());
        held.answers.insert(asked, may);
        Ok(may)
    }
}

/// `message`, an error's text, without the marks in what it quotes ([`LENT`]):
/// nobody is shown one.
pub(crate) fn unmarked(message: &str) -> std::borrow::Cow<'_, str> {
    use crate::core::sql_scan::contains_ignore_ascii_case;
    if !contains_ignore_ascii_case(message, LENT.as_bytes()) {
        return message.into();
    }
    let small = message.to_ascii_lowercase();
    let mut out = String::with_capacity(message.len());
    let mut from = 0;
    while let Some(at) = small[from..].find(LENT).map(|n| from + n) {
        let secret = at + LENT.len();
        let end = secret + small[secret..].bytes().take_while(u8::is_ascii_hexdigit).count();
        // (A name of the client's own that has the word stays.)
        let (start, end) = match end - secret {
            0..=32 => (end, end),
            _ if message[from..at].ends_with(", '") && message[end..].starts_with('\'') => (at - 3, end + 1),
            _ => (at, end),
        };
        out.push_str(&message[from..start]);
        from = end;
    }
    out.push_str(&message[from..]);
    out.into()
}

fn lender_at(held: &Held, mark: &str) -> Option<usize> {
    let at = usize::from_str_radix(mark.strip_prefix(held.secret.as_deref()?)?, 16).ok()?;
    (at < held.lenders.len()).then_some(at)
}

/// The sequence a declaration's argument `written` comes to when it is no
/// plain literal: that of a constant (`lower('S')`), or a bare name, which a
/// default reads as the sequence's own.
fn declared_name(written: &str) -> Option<String> {
    use crate::core::sql_scan::{contains_ignore_ascii_case, quoted_end};
    // (A call in it would take a value.)
    if contains_ignore_ascii_case(written, b"val") {
        return None;
    }
    if let Ok(constant) = crate::core::rql::column_default::constant_text(written) {
        return constant.map(|name| sequence::sequence_name_of(&name));
    }
    let name = written.split("::").next().unwrap_or(written).trim();
    let bare = match name.starts_with('"') {
        true => quoted_end(name.as_bytes(), 0, b'"') == name.len(),
        false => !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.')),
    };
    bare.then(|| sequence::sequence_name_of(name))
}

thread_local! {
    static STORED: Cell<bool> = const { Cell::new(false) };
}

/// Evaluates a column's stored default `expression` with `f`: whoever may
/// write the row takes its values, as a `DEFAULT nextval('s')` gives them,
/// unless it computes a sequence's name.
pub(crate) fn stored<T>(expression: &str, f: impl FnOnce() -> T) -> T {
    struct Before(bool);
    impl Drop for Before {
        fn drop(&mut self) {
            STORED.with(|s| s.set(self.0));
        }
    }
    if sequence_catalog::computes_a_name(expression) {
        return f();
    }
    let _before = Before(STORED.with(|s| s.replace(true)));
    f()
}

/// A column's stored default `expression` as it is written into the statement
/// that takes it: its sequence calls marked as asked nothing ([`stored`]).
pub(crate) fn stored_text(expression: &str) -> String {
    match sequence::session::asked() {
        Some(asked)
            if crate::core::sql_scan::contains_ignore_ascii_case(expression, b"val")
                && !sequence_catalog::computes_a_name(expression) =>
        {
            functions::lent_calls(expression, &asked.lend(None), &|_: &str| false, true)
        }
        _ => expression.to_string(),
    }
}

/// The refusal when who takes a value of the stored default `expression`, the
/// `nextval` of sequence `name` alone, may not: asked when that is named by
/// no literal, which the declaration was asked about.
pub(crate) fn ask_default(expression: &str, name: &str, database: u64) -> Result<(), String> {
    let literal = expression
        .strip_prefix("nextval('")
        .and_then(|rest| rest.strip_suffix("')"))
        .is_some_and(|inner| !inner.contains('\''));
    if literal || sequence::session::asked().is_none() || !sequence_catalog::computes_a_name(expression) {
        return Ok(());
    }
    // (`nextval(lower('S'))` alone counts by a counter of that very name,
    // which is no other's.)
    if name.contains(['(', '\'']) && sequence::explicit(database, name).is_none() {
        return Ok(());
    }
    ask("nextval", name, None)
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
    asked.held_to(func, name, mark)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_message_shows_no_mark() {
        let mark = format!("{LENT}{}", "0123456789abcdef".repeat(2));
        assert_eq!(
            unmarked(&format!("after 'CAST((nextval('s', '{mark}0')) AS bigint)' and g{mark}1f(2), é{}0", mark.to_uppercase())),
            "after 'CAST((nextval('s')) AS bigint)' and g(2), é"
        );
        for kept in ["no mark", "column \"x_lent_by_ada\" does not exist", "_lent_by_"] {
            assert_eq!(unmarked(kept), kept);
        }
    }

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
            row("s", "ann", "OWNER"),
            row("s", "bob", "USAGE"),
            row("t", "ann", "OWNER"),
            row("t", "bob", "SELECT"),
        ];
        let may = |role: &str, func: &str, name: &str| allowed(&rows, role, func, name, || match name {
            "t_id_seq" => vec!["t".to_string()],
            _ => Vec::new(),
        });
        assert!(may("ann", "setval", "s") && may("bob", "nextval", "s") && may("bob", "currval", "s"));
        assert!(!may("bob", "setval", "s") && !may("eve", "nextval", "s"));
        assert!(may("ann", "nextval", "t_id_seq") && may("bob", "currval", "t_id_seq"));
        assert!(!may("bob", "nextval", "t_id_seq") && !may("eve", "currval", "t_id_seq"));
        assert!(!may("ann", "nextval", "nobodys"));
        // What was granted on a column's sequence itself, and on its table.
        let rows = [
            row("t", "ann", "OWNER"),
            row("t", "ida", "INSERT"),
            row("t_id_seq", "uma", "USAGE"),
            row("t_id_seq", "public", "SELECT"),
        ];
        let may = |role: &str, func: &str| allowed(&rows, role, func, "t_id_seq", || vec!["t".to_string()]);
        assert!(may("uma", "nextval") && !may("uma", "setval") && may("eve", "last_value") && !may("eve", "nextval"));
        let may = |role: &str, func: &str| allowed(&rows[..2], role, func, "t_id_seq", || vec!["t".to_string()]);
        assert!(may("ida", "nextval") && may("ida", "currval") && !may("ida", "last_value"));
    }

    #[test]
    fn a_shared_sequence_is_asked_of_every_table_whose_it_is() {
        let of = |s: &str, t: &str, c: &str| (s.to_string(), t.to_string(), c.to_string());
        let columns = [
            of("ord_items_id_seq", "ord", "items_id"),
            of("ord_items_id_seq", "ord_items", "id"),
            // A partition's, or a copy's, which has none of its own.
            of("ord_items_id_seq", "ord_items_p1", "id"),
            of("s", "a", "x"),
            of("s", "b", "x"),
        ];
        assert_eq!(tables_of(&columns, "ord_items_id_seq"), ["ord", "ord_items"]);
        assert_eq!(tables_of(&columns, "s"), ["a", "b"]);
        // `ord_items.id` is called `no` now.
        let renamed = [columns[0].clone(), of("ord_items_id_seq", "ord_items", "no"), columns[2].clone()];
        assert_eq!(tables_of(&renamed, "ord_items_id_seq"), ["ord", "ord_items"]);
        assert!(tables_of(&columns, "t").is_empty());
        let row = |relation: &str, grantee: &str| AclRow {
            relation: relation.into(),
            grantee: grantee.into(),
            privilege: "OWNER".into(),
            grantor: String::new(),
            grantable: false,
        };
        let rows = [row("ord", "eve"), row("ord_items", "ann"), row("a", "ann"), row("b", "ann")];
        for (role, name, may) in [("eve", "ord_items_id_seq", false), ("ann", "ord_items_id_seq", false), ("ann", "s", true)] {
            for func in ["nextval", "currval", "setval", "last_value"] {
                assert_eq!(allowed(&rows, role, func, name, || tables_of(&columns, name)), may, "{role}: {func} of {name}");
            }
        }
    }
}
