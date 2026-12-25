//! The rights on one function of several with its name. The owner, the grants
//! and the marks of a function are rows of the ACL under its name
//! (`@function:f`), of every function of the name. Where a statement gives
//! one of several rights of its own, each has its rows from then on, under
//! its name and its types ([`key`]), told by the mark [`SIGNED`].
//!
//! What is under the name stays, for a release that knows no other, and for
//! who asks by the name alone: it allows what each of them allows
//! ([`settle`]).

use super::functions::{self, Routine, RoutineKind};
use super::overloads;
use super::privileges::{self, AclRow, DEFINER, NOEXECUTE};
use crate::core::database::Database;
use crate::core::mvcc::transaction::TxId;
use rclite::Arc;
use std::borrow::Cow;

/// The mark that a function has rows of its own; held by no role.
pub(crate) const SIGNED: &str = "SIGNED";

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

/// What the rows on `key` are under: a function's own where it has some, else
/// those of its name.
pub(crate) fn kept_under<'k>(rows: &[AclRow], key: &'k str) -> Cow<'k, str> {
    if !is_routine(key) {
        return Cow::Borrowed(key);
    }
    let has_own = |key: &str| rows.iter().any(|r| r.privilege == SIGNED && r.relation == key);
    // One a call was written with (`overloads`).
    if let Some((noun, called)) = key.split_once(':')
        && let Some((name, types)) = overloads::signature_of(called)
    {
        let own = signed(&noun[1..], &name, &types);
        return Cow::Owned(if has_own(&own) { own } else { format!("{noun}:{name}") });
    }
    Cow::Borrowed(if has_own(key) { key } else { of_the_name(key) })
}

/// Whether a function of the name `key` is, with rows of its own, is
/// `SECURITY DEFINER`.
pub(crate) fn one_is_definer(rows: &[AclRow], key: &str) -> bool {
    is_routine(key) && rows.iter().any(|r| r.privilege == DEFINER && r.relation != key && of_the_name(&r.relation) == key)
}

/// The name to list the rows on `key` under; `None` for those of a name whose
/// functions have their own.
pub(crate) fn listed<'k>(rows: &[AclRow], key: &'k str) -> Option<&'k str> {
    let of_it = |r: &AclRow| r.privilege == SIGNED && r.relation != key && of_the_name(&r.relation) == key;
    if rows.iter().any(of_it) {
        return None;
    }
    of_the_name(key).split_once(':').map(|(_, name)| name)
}

fn under(key: &str) -> String {
    format!("relation = {}", crate::auth::quote(key))
}

fn mark(key: &str) -> AclRow {
    AclRow { relation: key.to_string(), grantee: "-".to_string(), privilege: SIGNED.to_string(), grantor: "-".to_string(), grantable: false }
}

async fn of_the_kind(database: &Arc<Database>, noun: &str, name: &str, tx: Option<TxId>) -> Result<Vec<Routine>, String> {
    let mut found = functions::load(database, Some(name), tx).await?;
    found.retain(|r| r.kind.noun() == noun);
    Ok(found)
}

/// Gives each function `name` rows of its own, those the name has; whether
/// they have. The one of `new`, which has just been made, has none but the
/// mark.
pub(crate) async fn apart(database: &Arc<Database>, noun: &str, name: &str, new: Option<&Routine>, tx: Option<TxId>) -> Result<bool, String> {
    let found = of_the_kind(database, noun, name, tx).await?;
    let rows = privileges::load(database, tx).await?;
    if found.iter().filter(|r| new.is_none_or(|new| !r.same_types(new))).count() + usize::from(new.is_some()) < 2 {
        return are_apart(database, noun, name, tx).await;
    }
    let of_name = format!("@{noun}:{name}");
    for routine in &found {
        let own = key(routine);
        if rows.iter().any(|r| r.privilege == SIGNED && r.relation == own) || new.is_some_and(|new| routine.same_types(new)) {
            continue;
        }
        privileges::delete_where(database, &under(&own), tx).await?;
        for row in rows.iter().filter(|r| r.relation == of_name) {
            privileges::put(database, &AclRow { relation: own.clone(), ..row.clone() }, tx).await?;
        }
        privileges::put(database, &mark(&own), tx).await?;
    }
    if let Some(new) = new {
        let own = key(new);
        privileges::delete_where(database, &under(&own), tx).await?;
        privileges::put(database, &mark(&own), tx).await?;
    }
    Ok(true)
}

/// Whether a function `name` has rows of its own.
pub(crate) async fn are_apart(database: &Arc<Database>, noun: &str, name: &str, tx: Option<TxId>) -> Result<bool, String> {
    let of_name = format!("@{noun}:{name}");
    Ok(privileges::load(database, tx).await?.iter().any(|r| r.privilege == SIGNED && of_the_name(&r.relation) == of_name))
}

/// Writes under the name what each of its functions allows.
pub(crate) async fn settle(database: &Arc<Database>, noun: &str, name: &str, tx: Option<TxId>) -> Result<(), String> {
    let rows = privileges::load(database, tx).await?;
    let of_name = format!("@{noun}:{name}");
    let keys: Vec<String> = of_the_kind(database, noun, name, tx).await?.iter().map(key).collect();
    let signed = |key: &&String| rows.iter().any(|r| r.privilege == SIGNED && r.relation == **key);
    if keys.is_empty() || !keys.iter().all(|key| signed(&key)) {
        return Ok(());
    }
    let has = |key: &str, privilege: &str, grantee: Option<&str>| {
        rows.iter().any(|r| r.relation == key && r.privilege == privilege && grantee.is_none_or(|g| r.grantee == g))
    };
    let one = keys[0].as_str();
    let first = |privilege: &'static str| rows.iter().filter(move |r| r.relation == one && r.privilege == privilege);
    let mut kept: Vec<AclRow> = Vec::new();
    // Their owner where they have one, and else whom the name had.
    kept.extend(first("OWNER").filter(|r| keys.iter().all(|key| has(key, "OWNER", Some(r.grantee.as_str())))).cloned());
    if kept.is_empty() {
        kept.extend(rows.iter().filter(|r| r.relation == of_name && r.privilege == "OWNER").cloned());
    }
    kept.extend(first(DEFINER).filter(|_| keys.iter().all(|key| has(key, DEFINER, None))).cloned());
    kept.extend(rows.iter().find(|r| r.privilege == NOEXECUTE && keys.contains(&r.relation)).cloned());
    let mut grantees: Vec<&AclRow> = rows.iter().filter(|r| r.privilege == "EXECUTE" && keys.contains(&r.relation)).collect();
    grantees.sort_by(|a, b| a.grantee.cmp(&b.grantee));
    grantees.dedup_by(|a, b| a.grantee == b.grantee);
    let may = |key: &String, grantee: &str| !has(key, NOEXECUTE, None) || has(key, "EXECUTE", Some(grantee));
    kept.extend(grantees.into_iter().filter(|r| keys.iter().all(|key| may(key, &r.grantee))).cloned());
    privileges::delete_where(database, &under(&of_name), tx).await?;
    for row in kept {
        privileges::put(database, &AclRow { relation: of_name.clone(), ..row }, tx).await?;
    }
    Ok(())
}

/// [`settle`] of the name `key` is of, where it is a routine's.
pub(crate) async fn settle_key(database: &Arc<Database>, key: &str, tx: Option<TxId>) -> Result<(), String> {
    match of_the_name(key).split_once(':') {
        Some((noun, name)) if is_routine(key) => settle(database, &noun[1..], name, tx).await,
        _ => Ok(()),
    }
}

/// What the rows on `routine` are under now.
pub(crate) async fn standing(database: &Arc<Database>, routine: &Routine, tx: Option<TxId>) -> Result<String, String> {
    let rows = privileges::load(database, tx).await?;
    Ok(kept_under(&rows, &key(routine)).into_owned())
}

/// Gives `to`, which `from` is renamed to, the rights it had by `rows`, where
/// either name has functions with their own.
pub(crate) async fn follow(database: &Arc<Database>, rows: &[AclRow], from: &Routine, to: &Routine, tx: Option<TxId>) -> Result<(), String> {
    let (noun, was) = (from.kind.noun(), key(from));
    let had = kept_under(rows, &was).into_owned();
    let apart = apart(database, noun, &to.name, Some(to), tx).await?;
    if had != was && !apart {
        return Ok(());
    }
    let now = if apart { key(to) } else { format!("@{noun}:{}", to.name) };
    privileges::delete_where(database, &under(&now), tx).await?;
    for row in rows.iter().filter(|r| r.relation == had && r.privilege != SIGNED) {
        privileges::put(database, &AclRow { relation: now.clone(), ..row.clone() }, tx).await?;
    }
    if apart {
        privileges::put(database, &mark(&now), tx).await?;
    }
    privileges::delete_where(database, &under(&was), tx).await?;
    settle(database, noun, &from.name, tx).await?;
    settle(database, noun, &to.name, tx).await
}

/// Takes away what is kept on `routine`, which is gone; `last` is said of the
/// last of its kind with the name.
pub(crate) async fn forget(database: &Arc<Database>, routine: &Routine, last: bool, tx: Option<TxId>) -> Result<(), String> {
    let noun = routine.kind.noun();
    if last {
        let of_name = format!("@{noun}:{}", routine.name);
        for row in privileges::load(database, tx).await?.iter().filter(|r| r.privilege == SIGNED && of_the_name(&r.relation) == of_name) {
            privileges::delete_where(database, &under(&row.relation), tx).await?;
        }
        return privileges::delete_where(database, &under(&of_name), tx).await;
    }
    if are_apart(database, noun, &routine.name, tx).await? {
        privileges::delete_where(database, &under(&key(routine)), tx).await?;
        settle(database, noun, &routine.name, tx).await?;
    }
    Ok(())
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
        assert!(privileges::may_execute(&rows, "u", "@function:f(integer)"));
        assert!(privileges::may_execute(&rows, "u", "@function:f__rdb_of_17"));
        assert!(!privileges::may_execute(&rows, "u", "@function:f__rdb_of_19"));
        assert!(!privileges::may_execute(&rows, "u", "@function:f(text)"));
        assert!(privileges::is_definer(&rows, "@function:f(integer)") && !privileges::is_definer(&rows, "@function:f(text)"));
        assert!(privileges::is_definer(&rows, "@function:f"), "one of them is");
        assert_eq!((listed(&rows, "@function:f"), listed(&rows, "@function:f(integer)")), (None, Some("f")));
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
}
