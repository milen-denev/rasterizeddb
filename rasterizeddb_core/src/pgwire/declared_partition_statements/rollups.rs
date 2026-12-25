//! Continuous rollups (`rql::rollups`) on the wire: made, brought up to date
//! by the analytics job, and kept when the retention job drops what they
//! were made of.

use super::analytics::{Own, making, note, ran};
use super::*;
use crate::core::rql::analytics as settings;
use crate::core::rql::privileges;
use crate::core::rql::rollups::{self, Rollup, Stored};
use crate::core::rql::views::{self, ViewDef};
use std::collections::HashMap;
use std::sync::LazyLock;

/// How long a refresh waits for a partition's writers: one that is being
/// written to is read from the source anyway.
const WAIT_MS: u64 = 250;

/// The rows of a store left outside its row groups.
const FEW_ROWS: u64 = 20_000;

/// The role a rollup is refreshed as.
const ROLE: &str = "rdb_analytics";

fn refused((code, message): views::Refusal) -> Failure {
    refuse(code, message)
}

/// `CREATE MATERIALIZED VIEW … WITH (refresh = 'continuous') AS query`: its
/// store and its row in the session's transaction, and then, outside a
/// block, its first rows.
pub(in crate::pgwire) async fn create(
    database: &Arc<Database>,
    state: &mut SessionState,
    mut view: ViewDef,
    query: &str,
    every: Option<String>,
    with_data: bool,
) -> io::Result<Result<(), Failure>> {
    let columns_of = |table: &str| {
        let found = database.schema_view(table)?;
        Some(visible_fields(found.schema()).iter().map(|f| f.name.clone()).collect::<Vec<_>>())
    };
    let draft = match rollups::draft(query, columns_of) {
        Ok(draft) => draft,
        Err(e) => return Ok(Err(refused(e))),
    };
    let loaded = match load(database, state, &draft.source).await {
        // By time alone, or by a `partition_by` bucket and then time.
        Ok(Some(loaded))
            if matches!(loaded.kinds.last(), Some(Kind::Date | Kind::Timestamp | Kind::TimestampTz))
                && (loaded.kinds.len() == 1 || loaded.parent.analytics.as_ref().is_some_and(|o| o.partitions.is_some())) =>
        {
            loaded
        }
        Ok(_) => {
            return Ok(Err(refuse(
                "0A000",
                format!("\"{}\" is not partitioned by time: a continuous materialized view reads an analytics table", draft.source),
            )));
        }
        Err(e) => return Ok(Err(e)),
    };
    if !loaded.parent.partitions.is_empty() && rollups::partitions_of(&loaded.parent).is_none() {
        return Ok(Err(refuse("0A000", format!("\"{}\" has a partition without two ends in time", draft.source))));
    }
    // Its rows are read by the analytics job, a superuser, and kept for
    // everyone who may read the view.
    let message = "a continuous materialized view is not supported over a table with row-level security for this role";
    if let Some((code, message)) = Box::pin(policy_paths::held_refusal(database, state, &[query.to_string()], message)).await {
        return Ok(Err(refuse(code, message)));
    }
    // Nor through a function, which may be given another body later.
    if policy_paths::held_role(state) {
        match Box::pin(policy_paths::role_is_held(database, &state.principal.name, query, state.current_tx())).await {
            Ok(false) => {}
            Ok(true) => {
                return Ok(Err(refuse(
                    "0A000",
                    "a continuous materialized view of this role may not call a CREATE FUNCTION function in a database with row-level security",
                )));
            }
            Err((code, message)) => return Ok(Err(refuse(code, message))),
        }
    }
    // As each refresh will ask it (`ask`): refused before anything is made.
    if state.principal.may_administer()
        && let Some((code, message)) = Box::pin(privilege_statements::bodies_of_owners_refusal(database, state.current_tx(), query)).await
    {
        return Ok(Err(refuse(code, message)));
    }
    let types = match &draft.asks() {
        Some(ask) => match types_of(database, ask).await? {
            Ok(types) => types,
            Err(e) => return Ok(Err(e)),
        },
        None => Vec::new(),
    };
    // Its own name for ever: a rename of the view leaves it.
    let store = format!("{}{:x}_{:x}", rollups::STORE, settings::now(), crate::core::rql::catalog_model::oid_of(&view.name));
    let rollup = match draft.finish(&types, &view.columns, every, store, loaded.parent.keys.last().expect("a time key"), *loaded.kinds.last().expect("a time key")) {
        Ok(rollup) => rollup,
        Err(e) => return Ok(Err(refused(e))),
    };
    let kept = match types_of(database, &rollup.partial(&rollup.source, (None, None))).await? {
        Ok(kept) => kept,
        Err(e) => return Ok(Err(e)),
    };
    let columns: Vec<String> = rollup.kept_columns().iter().zip(&kept).map(|(name, ty)| format!("{name} {ty}")).collect();
    let using = if cfg!(feature = "columnar") { " USING columnar" } else { "" };
    let make = format!("CREATE TABLE {} (part BIGINT, kept BOOLEAN, {}){using}", quote_ident(&rollup.store), columns.join(", "));
    let was = std::mem::replace(&mut state.system_catalog, true);
    let made = run_internal_ddl(database, state, &make).await;
    state.system_catalog = was;
    if let Err(e) = made? {
        return Ok(Err(engine(e)));
    }
    // Its owner is on record before the job takes a turn at it, which reads
    // with that role's rights.
    let turn = making(database.id, &rollup.store).lock_owned().await;
    view.rollup = Some(Box::new(rollup));
    if let Err(e) = views::store(database, &view, false, state.current_tx()).await {
        return Ok(Err(engine(e)));
    }
    let me = &state.principal.name;
    let owner = privileges::AclRow {
        relation: view.name.clone(),
        grantee: me.clone(),
        privilege: "OWNER".into(),
        grantor: me.clone(),
        grantable: false,
    };
    if let Err(e) = privileges::put(database, &owner, state.current_tx()).await {
        return Ok(Err(engine(e)));
    }
    drop(turn);
    if with_data && state.transaction.is_none() {
        return Ok(refresh(database, &view, true).await.map(|_| ()));
    }
    Ok(Ok(()))
}

/// The SQL types of `query`'s columns.
async fn types_of(database: &Arc<Database>, query: &str) -> io::Result<Result<Vec<String>, Failure>> {
    let Some((fields, _)) = Box::pin(describe_query(database, query)).await?.filter(|(f, _)| !f.is_empty()) else {
        return Ok(Err(refuse("0A000", "the types of the query's columns could not be determined")));
    };
    let mut out = Vec::with_capacity(fields.len());
    for (_, ty) in &fields {
        match rollups::sql_type(ty) {
            Some(name) => out.push(name.to_string()),
            None => return Ok(Err(refuse("0A000", format!("a continuous materialized view cannot hold a {ty:?}")))),
        }
    }
    Ok(Ok(out))
}

/// What the job reads for `rollup`, for whom it may be read.
fn asked_of(rollup: &Rollup) -> String {
    rollup.partial(&rollup.source, (None, None))
}

/// The rollups over `table`, each with its view's name before it and, after,
/// whether row-level security holds the view's owner on what it reads.
pub(super) async fn of(database: &Arc<Database>, table: &str) -> Result<Vec<(String, Rollup, bool)>, Failure> {
    let mut found = Vec::new();
    for view in views::load(database, None, None).await.map_err(engine)? {
        let Some(rollup) = view.rollup.filter(|r| r.source.eq_ignore_ascii_case(table)) else { continue };
        let held = Box::pin(policy_paths::owner_is_held(database, &view.name, &asked_of(&rollup))).await.unwrap_or(true);
        found.push((view.name, *rollup, held));
    }
    Ok(found)
}

/// The statement that aggregates partition `name` into the store.
fn insert(rollup: &Rollup, name: &str, from: i64, kept: bool) -> String {
    let columns = rollup.kept_columns();
    let read: Vec<String> = columns.iter().map(|c| format!("__s.{c}")).collect();
    format!(
        "INSERT INTO {} (part, kept, {}) SELECT {from}, {kept}, {} FROM ({}) AS __s",
        quote_ident(&rollup.store),
        columns.join(", "),
        read.join(", "),
        rollup.partial(name, (None, None))
    )
}

/// Asks what the query of `rollup` reads of who the session is now, the
/// view's owner ([`policy_paths::enter_view_owner`]): of the query, and of the
/// functions it calls as they are now. What that allowed, for the statement
/// that writes the rows; none for a superuser.
async fn ask(database: &Arc<Database>, state: &mut SessionState, rollup: &Rollup) -> Result<Option<StdArc<crate::core::rights::Rights>>, Failure> {
    let query = asked_of(rollup);
    let around = state.begin_rights();
    let refusal = if state.principal.may_administer() {
        Box::pin(privilege_statements::bodies_of_owners_refusal(database, state.current_tx(), &query)).await
    } else {
        match Box::pin(privilege_statements::check(database, state, &query)).await {
            None => Box::pin(privilege_statements::called_reads_refusal(database, state, &query)).await,
            refusal => refusal,
        }
    };
    let asked = state.rights.as_ref().map(|rights| {
        rights.note(&rollup.store, crate::core::rights::INSERT);
        rights.asked()
    });
    state.rights = around;
    match refusal {
        Some(e) => Err(refused(e)),
        None => Ok(asked),
    }
}

/// Whether the owner of `view` may read what `rollup` does.
async fn may_fill(database: &Arc<Database>, own: &mut Own, view: &str, rollup: &Rollup) -> Result<(), Failure> {
    let was = policy_paths::enter_view_owner(database, &mut own.state, view).await.map_err(refused)?;
    let asked = ask(database, &mut own.state, rollup).await;
    policy_paths::leave_owner(&mut own.state, was);
    asked.map(|_| ())
}

/// Aggregates partition `name` into the store of `view` ([`insert`]): read
/// with the rights of the view's owner, asked now, and written as the
/// engine's.
async fn fill(database: &Arc<Database>, own: &mut Own, view: &str, rollup: &Rollup, name: &str, from: i64, kept: bool) -> Result<(), Failure> {
    let was = policy_paths::enter_view_owner(database, &mut own.state, view).await.map_err(refused)?;
    let ran = match ask(database, &mut own.state, rollup).await {
        Ok(asked) => {
            own.state.fills = Some(rollup.store.clone());
            own.state.asked_rights = asked;
            let ran = own.run(&insert(rollup, name, from, kept)).await;
            own.state.asked_rights = None;
            own.state.fills = None;
            ran
        }
        Err(e) => Err(e),
    };
    policy_paths::leave_owner(&mut own.state, was);
    ran
}

fn forget(rollup: &Rollup, from: i64) -> String {
    format!("DELETE FROM {} WHERE part = {from} AND NOT kept", quote_ident(&rollup.store))
}

/// Drops partition `name` of `table` with its groups kept in `rollups`, in
/// one transaction of `own`, which the caller ends if this fails.
pub(super) async fn keep(
    database: &Arc<Database>,
    own: &mut Own,
    rollups: &[(String, Rollup, bool)],
    table: &str,
    name: &str,
) -> Result<(), Failure> {
    let Some(view) = database.schema_view(table) else { return Ok(()) };
    let fields = visible_fields(view.schema());
    drop(view);
    let parent = dp::load(database, table, |key| field(&fields, key).and_then(Kind::of), None).await.map_err(engine)?;
    let partitions = parent.as_ref().and_then(rollups::partitions_of).unwrap_or_default();
    let Some((_, from, _)) = partitions.into_iter().find(|p| p.0 == name) else { return Ok(()) };
    let mut turns = Vec::new();
    for (_, r, _) in rollups {
        turns.push(making(database.id, &r.store).lock_owned().await);
    }
    own.run("BEGIN").await?;
    own.run(&format!("LOCK TABLE {} IN ACCESS EXCLUSIVE MODE", quote_ident(name))).await?;
    for (view, r, held) in rollups {
        // Not read again for an owner its policies hold (`refresh`), or who
        // may not read it: what the store has of it stays as it is.
        let why = match *held {
            true => Some("row-level security holds its owner".to_string()),
            false => match may_fill(database, own, view, r).await {
                Ok(()) => None,
                Err((code, message)) if code == "42501" && !message.contains("could not be read") => Some(message),
                Err(e) => return Err(e),
            },
        };
        if let Some(why) = why {
            log::warn!("analytics: \"{view}\" was not brought up to date with {name} before its retention: {why}");
            own.run(&format!("UPDATE {} SET kept = true WHERE part = {from} AND NOT kept", quote_ident(&r.store))).await?;
            continue;
        }
        own.run(&forget(r, from)).await?;
        fill(database, own, view, r, name, from, true).await?;
    }
    own.run(&format!("DROP TABLE {}", quote_ident(name))).await?;
    own.run("COMMIT").await
}

/// Brings the store of `view` up to date: every partition changed since its
/// rows were made, or with `all` unset only those left alone since the last
/// call. The number of partitions aggregated.
pub(in crate::pgwire) async fn refresh(database: &Arc<Database>, view: &ViewDef, all: bool) -> Result<u64, Failure> {
    /// The marks of the partitions at the last look, by store and name.
    static SEEN: LazyLock<std::sync::Mutex<HashMap<(String, String), u64>>> = LazyLock::new(Default::default);
    let Some(rollup) = &view.rollup else { return Ok(0) };
    // Row-level security put on the source since the view was made: the job
    // reads past it, for an owner it holds.
    if Box::pin(policy_paths::owner_is_held(database, &view.name, &asked_of(rollup))).await.map_err(|(code, message)| refuse(code, message))? {
        return Err(refuse(
            "0A000",
            format!(
                "\"{}\" is not refreshed: row-level security holds the view's owner on \"{}\", or may on what a function it calls reads",
                view.name, rollup.source
            ),
        ));
    }
    let Some(schema) = database.schema_view(&rollup.source) else { return Ok(0) };
    let fields = visible_fields(schema.schema());
    drop(schema);
    let parent = dp::load(database, &rollup.source, |key| field(&fields, key).and_then(Kind::of), None).await.map_err(engine)?;
    let Some(partitions) = parent.as_ref().and_then(rollups::partitions_of) else { return Ok(0) };
    let turn = making(database.id, &rollup.store);
    let _turn = turn.lock().await;
    let mut own = Own::new(database, ROLE);
    own.state.lock_timeout_ms = Some(WAIT_MS);
    let known = database.views.rollups.get(&rollup.store).map(|k| k.clone()).unwrap_or_default();
    // What is left of partitions that are gone, after a restart too.
    if known.is_empty() || known.keys().any(|name| !partitions.iter().any(|p| p.0 == *name)) {
        let there: Vec<String> = partitions.iter().map(|p| p.1.to_string()).collect();
        let among = if there.is_empty() { String::new() } else { format!(" AND part NOT IN ({})", there.join(", ")) };
        own.run(&format!("DELETE FROM {} WHERE NOT kept{among}", quote_ident(&rollup.store))).await?;
        if let Some(mut k) = database.views.rollups.get_mut(&rollup.store) {
            k.retain(|name, _| partitions.iter().any(|p| p.0 == *name));
        }
    }
    let mut done = 0;
    // The partitions of one stretch of time (one for each `partition_by`
    // bucket) share the store's rows of it: aggregated together.
    let mut stretches: Vec<(i64, i64, Vec<String>)> = Vec::new();
    for (name, from, to) in partitions {
        match stretches.last_mut() {
            Some(last) if (last.0, last.1) == (from, to) => last.2.push(name),
            _ => stretches.push((from, to, vec![name])),
        }
    }
    for (from, to, names) in stretches {
        let at = |mark| Stored { from, to, mark };
        if names.iter().all(|name| known.get(name).is_some_and(|s| *s == at(s.mark) && rollups::holds(database, name, s))) {
            continue;
        }
        let mut settled = true;
        for name in &names {
            let Some(crate::core::database::relation::Relation::Plain(table)) = database.relation(name) else { continue };
            let mark = table.mark_unchanged();
            let seen = SEEN.lock().unwrap_or_else(|e| e.into_inner()).insert((rollup.store.clone(), name.clone()), mark);
            settled &= seen == Some(mark);
        }
        if !all && !settled {
            continue;
        }
        match aggregate(database, &mut own, &view.name, rollup, &names, from).await {
            Ok(Some(marks)) => {
                for (name, mark) in names.into_iter().zip(marks) {
                    SEEN.lock().unwrap_or_else(|e| e.into_inner()).insert((rollup.store.clone(), name.clone()), mark);
                    database.views.rollups.entry(rollup.store.clone()).or_default().insert(name, at(mark));
                }
                done += 1;
            }
            Ok(None) => {}
            Err(e) => {
                own.rollback().await;
                return Err(e);
            }
        }
    }
    // Read by every reader of the view: in row groups at once, when there is
    // enough of it to matter.
    #[cfg(feature = "columnar")]
    if done > 0
        && let Some(crate::core::database::relation::Relation::Plain(store)) = database.relation(&rollup.store)
        && store.schema.special.is_columnar()
    {
        let figures = crate::core::columnar::store::figures(&store).await.map_err(|e| engine(e.to_string()))?;
        if super::analytics::slots(database, &rollup.store).await.saturating_sub(figures.frozen_slots) > FEW_ROWS {
            crate::core::columnar::store::freeze(&store, true).await.map_err(|e| engine(e.to_string()))?;
        }
    }
    Ok(done)
}

/// Writes the groups of partitions `names`, one stretch of time, in place of
/// those the store has of it, and tells the marks they go with; `None` when
/// their writers were in the way.
async fn aggregate(
    database: &Arc<Database>,
    own: &mut Own,
    view: &str,
    rollup: &Rollup,
    names: &[String],
    from: i64,
) -> Result<Option<Vec<u64>>, Failure> {
    own.run("BEGIN").await?;
    let mut marks = Vec::with_capacity(names.len());
    for name in names {
        // With this, every writer before has ended and none begins until the
        // COMMIT: the rows read are those the mark stands for.
        match own.run(&format!("LOCK TABLE {} IN SHARE MODE", quote_ident(name))).await {
            Err((code, _)) if matches!(code.as_str(), "55P03" | "42P01") => {
                own.rollback().await;
                return Ok(None);
            }
            other => other?,
        }
        let Some(crate::core::database::relation::Relation::Plain(table)) = database.relation(name) else {
            own.rollback().await;
            return Ok(None);
        };
        marks.push(table.mark_unchanged());
    }
    own.run(&forget(rollup, from)).await?;
    for name in names {
        fill(database, own, view, rollup, name, from, false).await?;
    }
    own.run("COMMIT").await?;
    Ok(Some(marks))
}

/// Seconds between two refreshes of `rollup`, the job running every `job`.
fn every(rollup: &Rollup, job: u64) -> u64 {
    let said = rollup.every.as_deref().and_then(|e| settings::older_than(0, e)).map_or(0, |at| (-at / 1_000_000) as u64);
    said.max(job)
}

/// The job's turn at the rollups: those whose time has come.
pub(super) async fn pass(database: &Arc<Database>) {
    if !database.has_table(views::VIEW_TABLE) {
        return;
    }
    let Ok(all) = views::load(database, None, None).await else { return };
    for view in all {
        let Some(rollup) = &view.rollup else { continue };
        let wait = every(rollup, 0) as i64 * 1_000_000;
        if ran(database.id, &view.name, "rollup").is_some_and(|r| settings::now() - r.at < wait) {
            continue;
        }
        let started = std::time::Instant::now();
        let done = refresh(database, &view, false).await;
        note(database.id, &view.name, "rollup", started, done.map_err(|(_, m)| m));
    }
}

/// The rollups and the seconds between their refreshes.
pub(super) async fn listed(database: &Arc<Database>, job: u64, tx: Option<TxId>) -> Vec<(String, u64)> {
    let mut out: Vec<(String, u64)> = views::load(database, None, tx)
        .await
        .unwrap_or_default()
        .into_iter()
        .filter_map(|v| v.rollup.as_ref().map(|r| (v.name.clone(), every(r, job))))
        .collect();
    out.sort();
    out
}
