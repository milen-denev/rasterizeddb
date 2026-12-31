//! The rights on one function of several with its name. The owner, the grants
//! and the marks of a function are rows of the ACL under its name
//! (`@function:f`), of every function of the name. Where a statement gives
//! one of several rights of its own, each has its rows from then on, under
//! its name and its types ([`key`]), told by the mark [`SIGNED`].
//!
//! What is under the name stays, for a release that knows no other, and for
//! who asks by the name alone: it allows what each of them allows
//! ([`settle`]). What such a release writes, it writes to the name. The rows
//! a function has of its own count only while the name's are what [`common`]
//! makes of them, so such a write is for every function of the name, as it
//! was meant. One that leaves the name's as they are (a REVOKE of what one of
//! them alone has) is not told from none.
//!
//! 1.2.10 tells the functions of a name apart by the number of their
//! arguments: `@function/2:f` for the one of two, with the mark [`OVERLOAD`].
//! They count while the name's rows are the sum of them ([`summed`]), and
//! are written anew by their types by the next statement that changes a right
//! of the name ([`apart`]).

use super::functions::{self, Routine, RoutineKind};
use super::overloads;
use super::privileges::{self, AclRow, DEFINER, NOEXECUTE};
use crate::core::database::Database;
use crate::core::mvcc::transaction::TxId;
use rclite::Arc;
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

/// The mark that a function has rows of its own; held by no role.
pub(crate) const SIGNED: &str = "SIGNED";
/// The same of 1.2.10's rows, which are told by a number of arguments.
const OVERLOAD: &str = "OVERLOAD";
/// Who holds a mark: no role.
const NOBODY: &str = "-";

/// The key of every function of a name: a `function`'s or a `procedure`'s.
pub(crate) fn name_key(noun: &str, name: &str) -> String {
    format!("@{noun}:{name}")
}

/// What the rights of a function of these types are kept under, where it has
/// its own: `@function:f(integer,text)`.
pub(crate) fn signed(noun: &str, name: &str, types: &[String]) -> String {
    format!("@{noun}:{name}({})", types.join(","))
}

/// What the rights on `routine` are asked for by ([`kept_under`]).
pub(crate) fn key(routine: &Routine) -> String {
    // (The types of a polymorphic one are the call's by now: those it was
    // declared with are in the name it is called by.)
    if let Some((name, types)) = overloads::signature_of(&routine.called) {
        let given: Vec<String> = types.into_iter().enumerate().filter(|(n, _)| !routine.is_out(*n)).map(|(_, ty)| ty).collect();
        return signed(routine.kind.noun(), &name, &given);
    }
    signed(routine.kind.noun(), &routine.name, &routine.input_types())
}

/// [`key`] of the routine a statement writes as `f(int, b text)`, or its name
/// alone.
pub(crate) fn key_of(noun: &str, written: &str) -> String {
    let name = |text: &str| privileges::name_of(text.trim());
    let Some(open) = written.find('(') else { return format!("@{noun}:{}", name(written)) };
    let kind = (noun == "procedure").then_some(RoutineKind::Procedure);
    let types = crate::core::sql_scan::matching_close(written, open).and_then(|close| functions::signature_types(kind, &written[open + 1..close]).ok());
    match types {
        Some(types) => signed(noun, &name(&written[..open]), &types),
        None => format!("@{noun}:{}", name(&written[..open])),
    }
}

fn is_routine(key: &str) -> bool {
    key.starts_with("@function:") || key.starts_with("@procedure:")
}

/// The name in a key, `@function:f` of `@function:f(integer)`.
fn of_the_name(key: &str) -> &str {
    if key.ends_with(')') { key.find('(').map_or(key, |open| &key[..open]) } else { key }
}

/// What 1.2.10's key `relation` is of: its kind, its number of arguments and
/// its name.
fn overload_of(relation: &str) -> Option<(&'static str, usize, &str)> {
    let (head, name) = relation.strip_prefix('@')?.split_once(':')?;
    let (kind, args) = head.split_once('/')?;
    let kind = ["function", "procedure"].into_iter().find(|k| *k == kind)?;
    Some((kind, args.parse().ok()?, name))
}

fn overload_key(noun: &str, name: &str, args: usize) -> String {
    format!("@{noun}/{args}:{name}")
}

/// The key of the name, where `relation` is the key of one function of it.
fn name_of_own(relation: &str) -> Option<Cow<'_, str>> {
    if let Some((noun, _, name)) = overload_of(relation) {
        return Some(Cow::Owned(name_key(noun, name)));
    }
    let of_name = of_the_name(relation);
    (is_routine(relation) && of_name != relation).then_some(Cow::Borrowed(of_name))
}

fn is_mark(row: &AclRow) -> bool {
    row.privilege == SIGNED || row.privilege == OVERLOAD
}

/// What rows allow, whoever granted it.
fn rights(rows: &[AclRow]) -> BTreeSet<(&str, &str, bool)> {
    rows.iter().map(|r| (r.grantee.as_str(), r.privilege.as_str(), r.grantable)).collect()
}

/// What 1.2.10 keeps under the name of functions that have `sets`.
fn summed(sets: &BTreeMap<String, Vec<AclRow>>) -> Vec<AclRow> {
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

/// What is kept under the name of functions that have `sets`: what each of
/// them allows.
fn common(sets: &BTreeMap<String, Vec<AclRow>>) -> Vec<AclRow> {
    let mut out: Vec<AclRow> = Vec::new();
    for row in sets.values().flatten() {
        let same = |r: &AclRow| r.grantee == row.grantee && r.privilege == row.privilege;
        if out.iter().any(same) {
            continue;
        }
        // (PUBLIC executes one that no mark forbids it.)
        let allows = |set: &Vec<AclRow>| set.iter().any(same) || (row.privilege == "EXECUTE" && !set.iter().any(|r| r.privilege == NOEXECUTE));
        if row.privilege == NOEXECUTE || sets.values().all(allows) {
            let grantable = sets.values().all(|set| set.iter().any(|r| same(r) && r.grantable));
            out.push(AclRow { grantable, ..row.clone() });
        }
    }
    out
}

/// The rows each function of the name `of_name` is has of its own, by the key
/// they are under; none where the name's are not what those make them.
fn told_apart(rows: &[AclRow], of_name: &str) -> BTreeMap<String, Vec<AclRow>> {
    let of_the_mark = |mark: &str| {
        let marked = rows.iter().filter(|r| r.privilege == mark && name_of_own(&r.relation).is_some_and(|name| name == of_name));
        let mut sets: BTreeMap<String, Vec<AclRow>> = marked.map(|r| (r.relation.clone(), Vec::new())).collect();
        for row in rows.iter().filter(|r| !is_mark(r)) {
            if let Some(set) = sets.get_mut(&row.relation) {
                set.push(row.clone());
            }
        }
        sets
    };
    if !rows.iter().any(|r| is_mark(r)) {
        return BTreeMap::new();
    }
    let named: Vec<AclRow> = rows.iter().filter(|r| r.relation == of_name).cloned().collect();
    // (1.2.10's first: it has written since where they still count.)
    let counted = of_the_mark(OVERLOAD);
    if !counted.is_empty() && rights(&summed(&counted)) == rights(&named) {
        return counted;
    }
    let by_types = of_the_mark(SIGNED);
    if !by_types.is_empty() && rights(&common(&by_types)) == rights(&named) {
        return by_types;
    }
    BTreeMap::new()
}

/// The key the rows are under that the function `own` is the key of has for
/// itself; `None` where its rights are those of its name.
fn own_rows(rows: &[AclRow], own: &str) -> Option<String> {
    // (Few are told apart, and this is asked at each call.)
    let of_name = of_the_name(own);
    if of_name == own || !rows.iter().any(|r| is_mark(r) && name_of_own(&r.relation).is_some_and(|name| name == of_name)) {
        return None;
    }
    let sets = told_apart(rows, of_name);
    if sets.contains_key(own) {
        return Some(own.to_string());
    }
    let (noun, name) = of_name.split_once(':')?;
    let types = own.get(of_name.len() + 1..own.len() - 1)?;
    let args = if types.is_empty() { 0 } else { crate::core::sql_scan::split_top_level(types, b',').len() };
    let counted = overload_key(&noun[1..], name, args);
    sets.contains_key(&counted).then_some(counted)
}

/// What the rows on `key` are under: a function's own where it has some, else
/// those of its name.
pub(crate) fn kept_under<'k>(rows: &[AclRow], key: &'k str) -> Cow<'k, str> {
    if !is_routine(key) {
        return Cow::Borrowed(key);
    }
    // One a call was written with (`overloads`).
    if let Some((noun, called)) = key.split_once(':')
        && let Some((name, types)) = overloads::signature_of(called)
    {
        return Cow::Owned(own_rows(rows, &signed(&noun[1..], &name, &types)).unwrap_or_else(|| format!("{noun}:{name}")));
    }
    match own_rows(rows, key) {
        Some(own) if own == key => Cow::Borrowed(key),
        Some(own) => Cow::Owned(own),
        None => Cow::Borrowed(of_the_name(key)),
    }
}

/// [`kept_under`] of `routine`.
pub(crate) fn key_for(rows: &[AclRow], routine: &Routine) -> String {
    kept_under(rows, &key(routine)).into_owned()
}

/// What the rows of every function `name` are under.
pub(crate) fn keys_of(rows: &[AclRow], noun: &str, name: &str) -> Vec<String> {
    let of_name = name_key(noun, name);
    let own: Vec<String> = told_apart(rows, &of_name).into_keys().collect();
    if own.is_empty() { vec![of_name] } else { own }
}

/// Whether a function of the name `key` is, with rows of its own, is
/// `SECURITY DEFINER`.
pub(crate) fn one_is_definer(rows: &[AclRow], key: &str) -> bool {
    is_routine(key) && of_the_name(key) == key && told_apart(rows, key).values().flatten().any(|r| r.privilege == DEFINER)
}

/// The name to list the rows on `key` under; `None` for those of a name whose
/// functions have their own, and for some that do not count.
pub(crate) fn listed<'k>(rows: &[AclRow], key: &'k str) -> Option<&'k str> {
    let shown = match name_of_own(key) {
        Some(of_name) => told_apart(rows, &of_name).contains_key(key),
        None => told_apart(rows, key).is_empty(),
    };
    shown.then(|| of_the_name(key).split_once(':').map(|(_, name)| name)).flatten()
}

/// The kind and the name of each routine whose functions are told apart.
pub(crate) fn names_told_apart(rows: &[AclRow]) -> Vec<(&'static str, String)> {
    let names: BTreeSet<Cow<'_, str>> = rows.iter().filter(|r| is_mark(r)).filter_map(|r| name_of_own(&r.relation)).collect();
    names
        .into_iter()
        .filter(|of_name| !told_apart(rows, of_name).is_empty())
        .filter_map(|of_name| {
            let (noun, name) = of_name.split_once(':')?;
            Some((if noun == "@procedure" { "procedure" } else { "function" }, name.to_string()))
        })
        .collect()
}

/// `rows` for a list by name: what a function has of its own, which counts,
/// under the key of its name.
pub(crate) fn by_name(rows: &[AclRow]) -> Cow<'_, [AclRow]> {
    if !rows.iter().any(|r| name_of_own(&r.relation).is_some()) {
        return Cow::Borrowed(rows);
    }
    let apart: Vec<String> = names_told_apart(rows).iter().map(|(noun, name)| name_key(noun, name)).collect();
    let mut out: Vec<AclRow> =
        rows.iter().filter(|r| name_of_own(&r.relation).is_none() && !apart.contains(&r.relation)).cloned().collect();
    for of_name in apart {
        for row in told_apart(rows, &of_name).into_values().flatten() {
            let row = AclRow { relation: of_name.clone(), ..row };
            if !out.contains(&row) {
                out.push(row);
            }
        }
    }
    Cow::Owned(out)
}

fn under(key: &str) -> String {
    format!("relation = {}", crate::auth::quote(key))
}

fn mark(key: &str) -> AclRow {
    AclRow { relation: key.to_string(), grantee: NOBODY.to_string(), privilege: SIGNED.to_string(), grantor: NOBODY.to_string(), grantable: false }
}

async fn of_the_kind(database: &Arc<Database>, noun: &str, name: &str, tx: Option<TxId>) -> Result<Vec<Routine>, String> {
    let mut found = functions::load(database, Some(name), tx).await?;
    found.retain(|r| r.kind.noun() == noun);
    Ok(found)
}

/// The keys of functions of the name `of_name` is that `rows` have marks of,
/// whether what is under them counts or not.
fn marked<'r>(rows: &'r [AclRow], of_name: &str) -> BTreeSet<&'r str> {
    let of_it = rows.iter().filter(|r| name_of_own(&r.relation).is_some_and(|name| name == of_name));
    of_it.map(|r| r.relation.as_str()).collect()
}

/// Gives each of `found` rows of its own by its types: those that `rows` hold
/// it to now.
async fn give_own(database: &Arc<Database>, rows: &[AclRow], found: &[Routine], tx: Option<TxId>) -> Result<(), String> {
    for routine in found {
        let own = key(routine);
        let had = kept_under(rows, &own);
        if had == own {
            continue;
        }
        privileges::delete_where(database, &under(&own), tx).await?;
        // (What forbids first: cut off, it is held to less, not to more.)
        let (forbids, allows): (Vec<&AclRow>, Vec<&AclRow>) =
            rows.iter().filter(|r| r.relation == *had && !is_mark(r)).partition(|r| r.privilege == NOEXECUTE);
        for row in forbids.into_iter().chain(allows) {
            privileges::put(database, &AclRow { relation: own.clone(), ..row.clone() }, tx).await?;
        }
        privileges::put(database, &mark(&own), tx).await?;
    }
    Ok(())
}

/// Gives each function `name` rows of its own, those that hold for it now;
/// whether they have. The one of `new`, which has just been made, has none
/// but the mark, until who made it writes them; [`settle`] is due then, and
/// after a change of any of them. A statement that is in no block holds
/// `privileges::naming_all` of the names from before the first of these to
/// after the last [`settle`]: another's between the two would find rows that
/// do not count yet.
pub(crate) async fn apart(database: &Arc<Database>, noun: &str, name: &str, new: Option<&Routine>, tx: Option<TxId>) -> Result<bool, String> {
    let mut found = of_the_kind(database, noun, name, tx).await?;
    if let Some(new) = new {
        found.retain(|r| !r.same_types(new));
    }
    let rows = privileges::load(database, tx).await?;
    if found.len() + usize::from(new.is_some()) < 2 && marked(&rows, &name_key(noun, name)).is_empty() {
        return Ok(false);
    }
    give_own(database, &rows, &found, tx).await?;
    match new {
        Some(new) => {
            let own = key(new);
            privileges::delete_where(database, &under(&own), tx).await?;
            privileges::put(database, &mark(&own), tx).await?;
        }
        // What follows changes what counts.
        None => settle(database, noun, name, tx).await?,
    }
    Ok(true)
}

/// Whether `rows` have marks of functions `name`, whether what is under them
/// counts or not.
pub(crate) fn are_apart(rows: &[AclRow], noun: &str, name: &str) -> bool {
    !marked(rows, &name_key(noun, name)).is_empty()
}

/// The key of the name that `key`, a routine's, is of.
pub(crate) fn name_of_key(key: &str) -> String {
    name_of_own(key).unwrap_or(Cow::Borrowed(key)).into_owned()
}

/// Writes under the name what each of its functions allows, once each has
/// rows of its own, and takes away what is kept for one that is gone.
pub(crate) async fn settle(database: &Arc<Database>, noun: &str, name: &str, tx: Option<TxId>) -> Result<(), String> {
    let rows = privileges::load(database, tx).await?;
    let of_name = name_key(noun, name);
    let marks = marked(&rows, &of_name);
    if marks.is_empty() {
        return Ok(());
    }
    let keys: Vec<String> = of_the_kind(database, noun, name, tx).await?.iter().map(key).collect();
    let signed = |key: &String| rows.iter().any(|r| r.privilege == SIGNED && r.relation == *key);
    if keys.is_empty() || !keys.iter().all(signed) {
        // The name's rows are what counts, and what 1.2.10 kept beside them
        // must not count again when they are the same once more.
        if told_apart(&rows, &of_name).is_empty() {
            for gone in marks.into_iter().filter(|key| overload_of(key).is_some()) {
                privileges::delete_where(database, &under(gone), tx).await?;
            }
        }
        return Ok(());
    }
    let own = |key: &String| rows.iter().filter(|r| r.relation == *key && !is_mark(r)).cloned().collect::<Vec<AclRow>>();
    let sets: BTreeMap<String, Vec<AclRow>> = keys.iter().map(|key| (key.clone(), own(key))).collect();
    let wanted: Vec<AclRow> = common(&sets).into_iter().map(|row| AclRow { relation: of_name.clone(), ..row }).collect();
    let is = |a: &AclRow, b: &AclRow| a.grantee == b.grantee && a.privilege == b.privilege;
    let gone = rows.iter().filter(|r| r.relation == of_name && !wanted.iter().any(|w| is(w, r)));
    // What allows goes first and what forbids goes last: cut off between two
    // of these, the functions are held to less, not to more.
    let (forbids, allows): (Vec<&AclRow>, Vec<&AclRow>) = gone.partition(|r| r.privilege == NOEXECUTE);
    for row in allows {
        delete(database, row, tx).await?;
    }
    let (first, then): (Vec<&AclRow>, Vec<&AclRow>) = wanted.iter().filter(|row| !rows.contains(row)).partition(|r| r.privilege == NOEXECUTE);
    for row in first.into_iter().chain(then) {
        privileges::put(database, row, tx).await?;
    }
    for row in forbids {
        delete(database, row, tx).await?;
    }
    for gone in marks.into_iter().filter(|marked| !keys.iter().any(|key| key == marked)) {
        privileges::delete_where(database, &under(gone), tx).await?;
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

/// [`settle`] of the name `key` is of, where it is a routine's.
pub(crate) async fn settle_key(database: &Arc<Database>, key: &str, tx: Option<TxId>) -> Result<(), String> {
    let of_name = name_of_own(key).unwrap_or(Cow::Borrowed(key));
    match of_name.split_once(':') {
        Some((noun, name)) if is_routine(&of_name) => settle(database, &noun[1..], name, tx).await,
        _ => Ok(()),
    }
}

/// What the rows on `routine` are under now, for some to be written there: by
/// its types where any function of its name has its own.
pub(crate) async fn standing(database: &Arc<Database>, routine: &Routine, tx: Option<TxId>) -> Result<String, String> {
    let rows = privileges::load(database, tx).await?;
    let (noun, own) = (routine.kind.noun(), key(routine));
    let of_name = name_key(noun, &routine.name);
    if marked(&rows, &of_name).is_empty() {
        return Ok(of_name);
    }
    // One that was just made has the mark alone ([`apart`]).
    let new = rows.iter().any(|r| r.relation == own) && rows.iter().filter(|r| r.relation == own).all(is_mark);
    if !new {
        apart(database, noun, &routine.name, None, tx).await?;
    }
    Ok(own)
}

/// Gives `to`, which `from` is renamed to, the rights it had by `rows`, where
/// either name has functions with their own.
pub(crate) async fn follow(database: &Arc<Database>, rows: &[AclRow], from: &Routine, to: &Routine, tx: Option<TxId>) -> Result<(), String> {
    let (noun, of_name) = (from.kind.noun(), name_key(from.kind.noun(), &from.name));
    let had = key_for(rows, from);
    let apart = apart(database, noun, &to.name, Some(to), tx).await?;
    if had == of_name && !apart {
        return Ok(());
    }
    let now = if apart { key(to) } else { name_key(noun, &to.name) };
    privileges::delete_where(database, &under(&now), tx).await?;
    for row in rows.iter().filter(|r| r.relation == had && !is_mark(r)) {
        privileges::put(database, &AclRow { relation: now.clone(), ..row.clone() }, tx).await?;
    }
    if apart {
        privileges::put(database, &mark(&now), tx).await?;
    }
    without(database, rows, noun, &from.name, tx).await?;
    settle(database, noun, &to.name, tx).await
}

/// After functions `name` went, whose rights were `rows`: those of the others
/// stay.
async fn without(database: &Arc<Database>, rows: &[AclRow], noun: &str, name: &str, tx: Option<TxId>) -> Result<(), String> {
    let of_name = name_key(noun, name);
    let left = of_the_kind(database, noun, name, tx).await?;
    let marks = marked(rows, &of_name);
    if left.is_empty() {
        for own in marks {
            privileges::delete_where(database, &under(own), tx).await?;
        }
        return privileges::delete_where(database, &under(&of_name), tx).await;
    }
    if marks.is_empty() {
        return Ok(());
    }
    give_own(database, rows, &left, tx).await?;
    settle(database, noun, name, tx).await
}

/// Takes away what is kept on `routine`, which is gone; `last` is said of the
/// last of its kind with the name.
pub(crate) async fn forget(database: &Arc<Database>, routine: &Routine, last: bool, tx: Option<TxId>) -> Result<(), String> {
    let noun = routine.kind.noun();
    if last {
        let of_name = name_key(noun, &routine.name);
        for own in marked(&privileges::load(database, tx).await?, &of_name) {
            privileges::delete_where(database, &under(own), tx).await?;
        }
        return privileges::delete_where(database, &under(&of_name), tx).await;
    }
    dropped(database, noun, &routine.name, tx).await
}

/// After a function `name` was dropped: its rights go, and those of the
/// others stay. Kept, one made later under the name had them.
pub(crate) async fn dropped(database: &Arc<Database>, noun: &str, name: &str, tx: Option<TxId>) -> Result<(), String> {
    let _naming = if tx.is_none() { Some(privileges::naming(database, &name_key(noun, name)).await) } else { None };
    let rows = privileges::load(database, tx).await?;
    without(database, &rows, noun, name, tx).await
}

/// After `routine` was written: its rights. One that is new is `maker`'s,
/// with the default privileges `maker` gives its functions (no one's for
/// `None`); one that was replaced keeps its own. Either is `SECURITY DEFINER`
/// if `definer`, and else is not. The others of its name keep theirs.
pub(crate) async fn stored(
    database: &Arc<Database>,
    routine: &Routine,
    replaced: bool,
    maker: Option<&str>,
    definer: Option<&str>,
    tx: Option<TxId>,
) -> Result<(), String> {
    let (noun, name) = (routine.kind.noun(), routine.name.as_str());
    let _naming = if tx.is_none() { Some(privileges::naming(database, &name_key(noun, name)).await) } else { None };
    if !replaced {
        // What the name has is of the others, or of one that is gone.
        let others = of_the_kind(database, noun, name, tx).await?.iter().any(|r| !r.same_types(routine));
        if others {
            apart(database, noun, name, Some(routine), tx).await?;
        } else {
            forget(database, routine, true, tx).await?;
        }
    }
    let key = standing(database, routine, tx).await?;
    let row = |grantee: &str, privilege: &str, grantor: &str| AclRow {
        relation: key.clone(),
        grantee: grantee.to_string(),
        privilege: privilege.to_string(),
        grantor: grantor.to_string(),
        grantable: false,
    };
    if !replaced && let Some(maker) = maker {
        privileges::put(database, &row(maker, "OWNER", maker), tx).await?;
        let rows = privileges::load(database, tx).await?;
        for given in privileges::DefaultKind::Functions.given_by(maker, &rows) {
            privileges::put(database, &row(&given.grantee, &given.privilege, maker), tx).await?;
        }
    }
    privileges::delete_where(database, &format!("{} AND privilege = '{DEFINER}'", under(&key)), tx).await?;
    if let Some(by) = definer {
        // Held by no role: a role's DROP or DROP OWNED would otherwise take
        // it away and change what the function does.
        privileges::put(database, &row(NOBODY, DEFINER, by), tx).await?;
    }
    settle(database, noun, name, tx).await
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

    fn row(relation: &str, grantee: &str, privilege: &str) -> AclRow {
        AclRow { relation: relation.into(), grantee: grantee.into(), privilege: privilege.into(), grantor: "o".into(), grantable: false }
    }

    #[test]
    fn a_function_has_its_own_rights_or_those_of_its_name() {
        let mut rows = vec![row("@function:f", "o", "OWNER"), row("@function:f", "public", NOEXECUTE)];
        assert_eq!(key_of("function", "public.f(int, b varchar(3))"), "@function:f(integer,character varying)");
        assert_eq!(kept_under(&rows, "@function:f(integer)"), "@function:f");
        assert!(!privileges::may_execute(&rows, "u", "@function:f(integer)"));
        rows.extend([row("@function:f(integer)", "o", "OWNER"), row("@function:f(integer)", "-", SIGNED), row("@function:f(integer)", "-", DEFINER)]);
        rows.extend([row("@function:f(text)", "o", "OWNER"), row("@function:f(text)", "-", SIGNED), row("@function:f(text)", "public", NOEXECUTE)]);
        assert!(privileges::may_execute(&rows, "u", "@function:f(integer)"));
        assert!(privileges::may_execute(&rows, "u", "@function:f__rdb_of_17"));
        assert!(!privileges::may_execute(&rows, "u", "@function:f__rdb_of_19"));
        assert!(!privileges::may_execute(&rows, "u", "@function:f(text)"));
        assert!(privileges::is_definer(&rows, "@function:f(integer)") && !privileges::is_definer(&rows, "@function:f(text)"));
        assert!(privileges::is_definer(&rows, "@function:f"), "one of them is");
        assert_eq!((listed(&rows, "@function:f"), listed(&rows, "@function:f(integer)")), (None, Some("f")));
        assert_eq!(keys_of(&rows, "function", "f"), ["@function:f(integer)", "@function:f(text)"]);
        assert_eq!(names_told_apart(&rows), [("function", "f".to_string())]);
        assert_eq!(kept_under(&rows, "t(a)"), "t(a)");
    }

    #[test]
    fn a_procedure_that_is_told_by_its_types_has_its_own_rights() {
        let sql = "CREATE PROCEDURE p(IN a int, OUT b text) LANGUAGE sql AS 'SELECT 1'";
        let Some(Ok(functions::RoutineStatement::Create { mut routine, .. })) = functions::parse_routine_statement(sql) else { panic!("{sql}") };
        let own = key(&routine);
        assert_eq!(own, "@procedure:p(integer)");
        routine.called = "p__rdb_of_17_19".to_string();
        assert_eq!(key(&routine), own);
    }

    /// What a release that knows the name alone writes there is for each of
    /// its functions.
    ///
    /// Mutation: `told_apart` that does not compare with the name's rows.
    #[test]
    fn a_write_to_the_name_is_for_every_function_of_it() {
        let own = |types: &str| format!("@function:f({types})");
        let mut rows = vec![row("@function:f", "o", "OWNER"), row("@function:f", "public", NOEXECUTE)];
        for types in ["integer", "text"] {
            rows.extend([row(&own(types), "o", "OWNER"), row(&own(types), "-", SIGNED), row(&own(types), "public", NOEXECUTE)]);
        }
        rows.push(row("@function:f(integer)", "u", "EXECUTE"));
        assert!(privileges::may_execute(&rows, "u", "@function:f(integer)") && !privileges::may_execute(&rows, "u", "@function:f(text)"));
        assert_eq!(by_name(&rows).iter().filter(|r| r.relation == "@function:f").count(), 3, "each right once");
        rows.push(row("@function:f", "w", "EXECUTE"));
        assert_eq!(kept_under(&rows, "@function:f(integer)"), "@function:f");
        assert!(privileges::may_execute(&rows, "w", "@function:f(text)") && !privileges::may_execute(&rows, "u", "@function:f(integer)"));
        assert_eq!((listed(&rows, "@function:f"), listed(&rows, "@function:f(integer)")), (Some("f"), None));
    }

    /// The rows 1.2.10 left, by the number of arguments.
    ///
    /// Mutations: `summed` of an owner that not all have; an `own_rows` that
    /// looks for the types alone.
    #[test]
    fn the_functions_1_2_10_told_apart_by_number_stay_apart() {
        let mut rows = vec![
            row("@function:f", "public", NOEXECUTE),
            row("@function:f", "u", "EXECUTE"),
            row("@function/1:f", "a", "OWNER"),
            row("@function/1:f", "public", NOEXECUTE),
            row("@function/1:f", "-", OVERLOAD),
            row("@function/2:f", "b", "OWNER"),
            row("@function/2:f", "u", "EXECUTE"),
            row("@function/2:f", "-", OVERLOAD),
            row("@function/2:f", "-", DEFINER),
        ];
        assert_eq!(kept_under(&rows, "@function:f(integer)"), "@function/1:f");
        assert_eq!(kept_under(&rows, "@function:f(integer,text)"), "@function/2:f");
        assert_eq!(kept_under(&rows, "@function:f()"), "@function:f");
        let (one, two) = ("@function:f(text)", "@function:f(text,text)");
        assert_eq!((privileges::owner_of(&rows, one), privileges::owner_of(&rows, two)), (Some("a"), Some("b")));
        assert!(!privileges::may_execute(&rows, "u", one) && privileges::may_execute(&rows, "w", two));
        assert!(!privileges::is_definer(&rows, one) && privileges::is_definer(&rows, two) && privileges::is_definer(&rows, "@function:f"));
        assert_eq!(keys_of(&rows, "function", "f"), ["@function/1:f", "@function/2:f"]);
        assert_eq!(by_name(&rows).iter().filter(|r| r.privilege == "OWNER" && r.relation == "@function:f").count(), 2);
        // An earlier release's REVOKE.
        rows.retain(|r| !(r.relation == "@function:f" && r.privilege == "EXECUTE"));
        assert_eq!(kept_under(&rows, two), "@function:f");
        assert!(!privileges::may_execute(&rows, "u", two));
    }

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
