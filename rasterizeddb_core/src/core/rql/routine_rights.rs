//! The owner, the grants and the `SECURITY DEFINER` mark of each overload of
//! a function or a procedure (`functions::Routine`: a name and a number of
//! arguments).
//!
//! Releases before 1.2.10 keep them by the name alone, `@function:f`, and so
//! does this one while every overload has the same ones: a database with no
//! function of that kind reads as it always did. Where they differ, each
//! overload has its own rows beside those, `@function/2:f` for the one of two
//! arguments, with an [`OVERLOAD`] marker, and the rows of the name are for
//! the earlier releases, which read no others: every grant, as such a release
//! would have written them, but an owner or a `SECURITY DEFINER` mark only
//! where all the overloads share it ([`summed`]).
//!
//! What an earlier release writes, it writes to the name. The overloads' own
//! rows count only while the name's are the sum of them, so such a write is
//! for every overload, as it was meant. One that leaves the sum as it is (a
//! REVOKE that another overload had) is not told from none: RELEASES.md says
//! to repeat it.

use std::collections::{BTreeMap, BTreeSet};

use rclite::Arc;

use super::functions::Routine;
use super::privileges::{self, AclRow, DEFINER};
use crate::core::database::Database;
use crate::core::mvcc::TxId;

/// The marker row of an overload that has rows of its own: one may hold no
/// other.
const OVERLOAD: &str = "OVERLOAD";
/// Who holds a marker: no role.
const NOBODY: &str = "-";

/// The rows of each overload, by its number of arguments, under the key of
/// the name.
pub type Overloads = BTreeMap<usize, Vec<AclRow>>;

/// The key of every overload of `name`, a `function` or a `procedure`.
pub fn name_key(kind: &str, name: &str) -> String {
    format!("@{kind}:{name}")
}

fn overload_key(kind: &str, name: &str, args: usize) -> String {
    format!("@{kind}/{args}:{name}")
}

/// What `relation` is the key of, if an overload's: its kind, its number of
/// arguments and its name.
fn overload_of(relation: &str) -> Option<(&'static str, usize, &str)> {
    let (head, name) = relation.strip_prefix('@')?.split_once(':')?;
    let (kind, args) = head.split_once('/')?;
    let kind = ["function", "procedure"].into_iter().find(|k| *k == kind)?;
    Some((kind, args.parse().ok()?, name))
}

/// What rows allow, whoever granted it.
fn rights(rows: &[AclRow]) -> BTreeSet<(&str, &str, bool)> {
    rows.iter().map(|r| (r.grantee.as_str(), r.privilege.as_str(), r.grantable)).collect()
}

/// The rows of the name of overloads that have `sets`.
fn summed(sets: &Overloads) -> Vec<AclRow> {
    let mut out: Vec<AclRow> = Vec::new();
    for row in sets.values().flatten() {
        let same = |r: &AclRow| r.grantee == row.grantee && r.privilege == row.privilege;
        if matches!(row.privilege.as_str(), "OWNER" | DEFINER) && !sets.values().all(|set| set.iter().any(same)) {
            continue;
        }
        match out.iter_mut().find(|r| same(r)) {
            Some(there) => there.grantable |= row.grantable,
            None => out.push(row.clone()),
        }
    }
    out
}

/// The overloads of `name` that have rows of their own, and those; none when
/// the name's rows are not the sum of them.
fn told_apart(rows: &[AclRow], kind: &str, name: &str) -> Overloads {
    let key = name_key(kind, name);
    let (mut sets, mut marked) = (Overloads::new(), BTreeSet::new());
    for row in rows {
        let Some((_, args, _)) = overload_of(&row.relation).filter(|(k, _, n)| *k == kind && *n == name) else { continue };
        if row.privilege == OVERLOAD {
            marked.insert(args);
            sets.entry(args).or_default();
        } else {
            sets.entry(args).or_default().push(AclRow { relation: key.clone(), ..row.clone() });
        }
    }
    sets.retain(|args, _| marked.contains(args));
    let of_the_name: Vec<AclRow> = rows.iter().filter(|r| r.relation == key).cloned().collect();
    if rights(&summed(&sets)) != rights(&of_the_name) {
        sets.clear();
    }
    sets
}

/// The key that `rows` keep the rights of the overload of `name` with `args`
/// arguments under: what `privileges::may_execute`, `owns`, `owner_of` and
/// `is_definer` are asked with.
pub fn key_of(rows: &[AclRow], kind: &str, name: &str, args: usize) -> String {
    let own = overload_key(kind, name, args);
    // (Few are told apart, and this is asked at each call.)
    if rows.iter().any(|r| r.privilege == OVERLOAD && r.relation == own) && told_apart(rows, kind, name).contains_key(&args) {
        own
    } else {
        name_key(kind, name)
    }
}

/// [`key_of`] of `routine`.
pub fn key_for(rows: &[AclRow], routine: &Routine) -> String {
    key_of(rows, routine.kind.noun(), &routine.name, routine.arg_types.len())
}

/// The keys of every overload of `name` that `rows` know of.
pub fn keys_of(rows: &[AclRow], kind: &str, name: &str) -> Vec<String> {
    let apart = told_apart(rows, kind, name);
    if apart.is_empty() { vec![name_key(kind, name)] } else { apart.into_keys().map(|args| overload_key(kind, name, args)).collect() }
}

/// The rows of each overload of `name`: `there` are those there are.
pub fn overloads(rows: &[AclRow], kind: &str, name: &str, there: &[usize]) -> Overloads {
    let key = name_key(kind, name);
    let mut apart = told_apart(rows, kind, name);
    there
        .iter()
        .map(|args| {
            let own = apart.remove(args);
            (*args, own.unwrap_or_else(|| rows.iter().filter(|r| r.relation == key).cloned().collect()))
        })
        .collect()
}

/// The rows the catalogue keeps for `sets`: each overload's own as well when
/// they differ, or when `apart`.
fn laid_out(kind: &str, name: &str, sets: &Overloads, apart: bool) -> Vec<AclRow> {
    let Some(first) = sets.values().next() else { return Vec::new() };
    if !apart && sets.values().all(|set| rights(set) == rights(first)) {
        return first.clone();
    }
    let mut out = Vec::new();
    for (args, set) in sets {
        let relation = overload_key(kind, name, *args);
        out.extend(set.iter().map(|row| AclRow { relation: relation.clone(), ..row.clone() }));
        out.push(AclRow {
            relation,
            grantee: NOBODY.to_string(),
            privilege: OVERLOAD.to_string(),
            grantor: NOBODY.to_string(),
            grantable: false,
        });
    }
    out.extend(summed(sets));
    out
}

/// Makes `sets` the rows of `name`: what is there already is not written
/// again, and what is not among them goes.
async fn write(database: &Arc<Database>, kind: &str, name: &str, sets: &Overloads, apart: bool, tx: Option<TxId>) -> Result<(), String> {
    let key = name_key(kind, name);
    let mut there = privileges::load(database, tx).await?;
    there.retain(|r| r.relation == key || overload_of(&r.relation).is_some_and(|(k, _, n)| k == kind && n == name));
    let wanted = laid_out(kind, name, sets, apart);
    let is = |a: &AclRow, b: &AclRow| a.relation == b.relation && a.grantee == b.grantee && a.privilege == b.privilege;
    let gone: Vec<&AclRow> = there.iter().filter(|row| !wanted.iter().any(|w| is(w, row))).collect();
    // What allows goes first and what forbids goes last: cut off between two
    // of these, the routine is held to less, not to more.
    let (forbids, allows): (Vec<&AclRow>, Vec<&AclRow>) = gone.into_iter().partition(|row| row.privilege == privileges::NOEXECUTE);
    for row in allows {
        delete(database, row, tx).await?;
    }
    for row in wanted.iter().filter(|row| !there.contains(row)) {
        privileges::put(database, row, tx).await?;
    }
    for row in forbids {
        delete(database, row, tx).await?;
    }
    Ok(())
}

async fn delete(database: &Arc<Database>, row: &AclRow, tx: Option<TxId>) -> Result<(), String> {
    let filter = format!(
        "relation = {} AND grantee = {} AND privilege = {}",
        crate::auth::quote(&row.relation),
        crate::auth::quote(&row.grantee),
        crate::auth::quote(&row.privilege)
    );
    privileges::delete_where(database, &filter, tx).await
}

/// The numbers of arguments of the overloads of `name` that `tx` sees.
pub async fn there(database: &Arc<Database>, kind: &str, name: &str, tx: Option<TxId>) -> Result<Vec<usize>, String> {
    let found = super::functions::load(database, Some(name), tx).await?;
    Ok(found.iter().filter(|r| r.kind.noun() == kind).map(|r| r.arg_types.len()).collect())
}

/// After `routine` was written: its rights. One that is new is `maker`'s,
/// with the default privileges `maker` gives its functions (no one's for
/// `None`); one that was replaced keeps its own. Either is `SECURITY DEFINER`
/// if `definer`, and else is not. Its other overloads keep theirs.
pub async fn stored(
    database: &Arc<Database>,
    routine: &Routine,
    replaced: bool,
    maker: Option<&str>,
    definer: Option<&str>,
    tx: Option<TxId>,
) -> Result<(), String> {
    let (kind, name, args) = (routine.kind.noun(), routine.name.as_str(), routine.arg_types.len());
    let key = name_key(kind, name);
    let row = |grantee: &str, privilege: &str, grantor: &str| AclRow {
        relation: key.clone(),
        grantee: grantee.to_string(),
        privilege: privilege.to_string(),
        grantor: grantor.to_string(),
        grantable: false,
    };
    let _naming = if tx.is_none() { Some(privileges::naming(database, &key).await) } else { None };
    let rows = privileges::load(database, tx).await?;
    let mut sets = overloads(&rows, kind, name, &there(database, kind, name, tx).await?);
    let mine = sets.entry(args).or_default();
    if replaced {
        mine.retain(|r| r.privilege != DEFINER);
    } else {
        // What the name has is of its other overloads, or of one that is gone.
        mine.clear();
        if let Some(maker) = maker {
            mine.push(row(maker, "OWNER", maker));
            let defaults = privileges::DefaultKind::Functions.relation(maker);
            mine.extend(rows.iter().filter(|r| r.relation == defaults).map(|r| row(&r.grantee, &r.privilege, maker)));
        }
    }
    if let Some(by) = definer {
        // Held by no role: a role's DROP or DROP OWNED would otherwise take
        // it away and change what the function does.
        mine.push(row(NOBODY, DEFINER, by));
    }
    write(database, kind, name, &sets, false, tx).await
}

/// After an overload of `name` was dropped: its rights go, and those of the
/// others stay. Kept, a routine made later under the name had them.
pub async fn dropped(database: &Arc<Database>, kind: &str, name: &str, tx: Option<TxId>) -> Result<(), String> {
    let _naming = if tx.is_none() { Some(privileges::naming(database, &name_key(kind, name)).await) } else { None };
    let rows = privileges::load(database, tx).await?;
    let sets = overloads(&rows, kind, name, &there(database, kind, name, tx).await?);
    write(database, kind, name, &sets, false, tx).await
}

/// Gives each overload of `name` rows of its own, for some to be changed
/// before [`settle`]; `false` when there is one, whose are the name's. A
/// statement that is in no block holds `privileges::naming_all` of the names
/// from before the first of these to after the last [`settle`]: another's
/// `settle` between the two would take the rows it is about to change away.
pub async fn tell_apart(database: &Arc<Database>, kind: &str, name: &str, tx: Option<TxId>) -> Result<bool, String> {
    let there = there(database, kind, name, tx).await?;
    if there.len() < 2 {
        return Ok(false);
    }
    let rows = privileges::load(database, tx).await?;
    write(database, kind, name, &overloads(&rows, kind, name, &there), true, tx).await?;
    Ok(true)
}

/// After the own rows of overloads of `name` were changed: the name's are
/// their sum again. They stay as they are when an overload has no rows of its
/// own any more ([`OVERLOAD`]): what is left is not all the name's rights.
pub async fn settle(database: &Arc<Database>, kind: &str, name: &str, tx: Option<TxId>) -> Result<(), String> {
    let key = name_key(kind, name);
    let (mut sets, mut marked) = (Overloads::new(), BTreeSet::new());
    for row in privileges::load(database, tx).await? {
        let Some((_, args, _)) = overload_of(&row.relation).filter(|(k, _, n)| *k == kind && *n == name) else { continue };
        let set = sets.entry(args).or_default();
        if row.privilege == OVERLOAD {
            marked.insert(args);
        } else {
            set.push(AclRow { relation: key.clone(), ..row });
        }
    }
    sets.retain(|args, _| marked.contains(args));
    if sets.is_empty() || there(database, kind, name, tx).await?.iter().any(|args| !marked.contains(args)) {
        return Ok(());
    }
    write(database, kind, name, &sets, false, tx).await
}

/// The kind and the name of each routine whose overloads are told apart.
pub fn names_told_apart(rows: &[AclRow]) -> Vec<(&'static str, String)> {
    let mut names: Vec<(&'static str, String)> = rows
        .iter()
        .filter(|r| r.privilege == OVERLOAD)
        .filter_map(|r| overload_of(&r.relation).map(|(kind, _, name)| (kind, name.to_string())))
        .collect();
    names.sort();
    names.dedup();
    names.retain(|(kind, name)| !told_apart(rows, kind, name).is_empty());
    names
}

/// `rows` for a list by name: what an overload has of its own, which counts,
/// under the key of its name.
pub fn by_name(rows: &[AclRow]) -> std::borrow::Cow<'_, [AclRow]> {
    if !rows.iter().any(|r| overload_of(&r.relation).is_some()) {
        return std::borrow::Cow::Borrowed(rows);
    }
    let apart = names_told_apart(rows);
    let keys: Vec<String> = apart.iter().map(|(kind, name)| name_key(kind, name)).collect();
    let mut out: Vec<AclRow> =
        rows.iter().filter(|r| overload_of(&r.relation).is_none() && !keys.contains(&r.relation)).cloned().collect();
    for (kind, name) in apart {
        for row in told_apart(rows, kind, &name).into_values().flatten() {
            if !out.contains(&row) {
                out.push(row);
            }
        }
    }
    std::borrow::Cow::Owned(out)
}

/// What a front end that keeps its own procedures (`__rdb_routines`, which
/// has no owner) asks its session, before and after it writes one, and before
/// it records a table's names. The session knows the role and reads and writes
/// the rights in its transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FrontEnd {
    /// May the role make one?
    Make,
    /// May it replace or drop this one?
    Change,
    /// It made this one.
    Own,
    /// This one is gone.
    Forget,
    /// May the session run this one's body, which runs with its rights? Asked
    /// where a tenancy policy is installed; without one, any may.
    Run,
    /// Is the table of this name the role's? The answer's tag is
    /// [`NO_TABLE`] when there is none.
    Table,
}

/// What a front end's question is answered with.
pub(crate) const ANSWERED: &str = "RDB ROUTINE";
pub(crate) const NO_TABLE: &str = "RDB NO TABLE";

const FRONT_END: &str = "RDB ROUTINE ";

/// The key of a front end's procedure, by the `dialect` it is kept under.
pub(crate) fn front_end_key(dialect: &str, name: &str) -> String {
    format!("@routine:{dialect}:{name}")
}

/// `asked` of procedure `name`, as the front end sends it: a statement of its
/// own (`PgBridge::system_query`), which none of a client's is.
pub(crate) fn front_end(asked: FrontEnd, dialect: &str, name: &str) -> String {
    let name: String = name.bytes().map(|b| format!("{b:02x}")).collect();
    format!("{FRONT_END}{asked:?} {dialect} {name}")
}

/// What [`front_end`] wrote: what is asked, and the procedure's key, or the
/// table's name.
pub(crate) fn read_front_end(statement: &str) -> Option<(FrontEnd, String)> {
    let mut words = statement.strip_prefix(FRONT_END)?.split(' ');
    let (asked, dialect, name) = (words.next()?, words.next()?, words.next()?);
    let asked = [FrontEnd::Make, FrontEnd::Change, FrontEnd::Own, FrontEnd::Forget, FrontEnd::Run, FrontEnd::Table]
        .into_iter()
        .find(|a| format!("{a:?}") == asked)?;
    let bytes: Option<Vec<u8>> =
        (0..name.len()).step_by(2).map(|i| u8::from_str_radix(name.get(i..i + 2)?, 16).ok()).collect();
    let name = String::from_utf8(bytes?).ok()?;
    Some((asked, if asked == FrontEnd::Table { name } else { front_end_key(dialect, &name) }))
}

/// Whether `role` may replace or drop the front end's procedure of `key`: its
/// owner, and for one that has none (made before 1.2.10) the database's.
pub(crate) fn may_change_front_ends(rows: &[AclRow], role: &str, key: &str) -> bool {
    match privileges::owner_of(rows, key) {
        Some(_) => privileges::owns(rows, role, key),
        None => privileges::owns(rows, role, privileges::DATABASE_KEY),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_front_ends_procedure_is_its_owners_or_the_databases() {
        assert_eq!(
            read_front_end(&front_end(FrontEnd::Change, "mysql", "o'd d;")),
            Some((FrontEnd::Change, "@routine:mysql:o'd d;".to_string()))
        );
        assert_eq!(read_front_end(&front_end(FrontEnd::Table, "tsql", "t")), Some((FrontEnd::Table, "t".to_string())));
        assert_eq!(read_front_end(&front_end(FrontEnd::Run, "tsql", "p")), Some((FrontEnd::Run, "@routine:tsql:p".to_string())));
        assert_eq!(read_front_end("SELECT 1"), None);
        let owner = |relation: &str, grantee: &str| AclRow {
            relation: relation.into(),
            grantee: grantee.into(),
            privilege: "OWNER".into(),
            grantor: grantee.into(),
            grantable: false,
        };
        let rows = [owner(privileges::DATABASE_KEY, "dba"), owner("@routine:mysql:p", "ann")];
        assert!(may_change_front_ends(&rows, "ann", "@routine:mysql:p"));
        assert!(!may_change_front_ends(&rows, "dba", "@routine:mysql:p") && !may_change_front_ends(&rows, "eve", "@routine:mysql:p"));
        assert!(may_change_front_ends(&rows, "dba", "@routine:tsql:p") && !may_change_front_ends(&rows, "ann", "@routine:tsql:p"));
    }
}
