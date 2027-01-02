//! Continuous rollups (`rql::rollups`) on the wire: made, brought up to date
//! by the analytics job, and kept when the retention job drops what they
//! were made of.

use super::analytics::{Own, making, note};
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
            if (matches!(loaded.kinds.last(), Some(Kind::Date | Kind::Timestamp | Kind::TimestampTz)) || loaded.parent.time_unit().is_some())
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
    let time = loaded.parent.keys.last().expect("a time key");
    let mut rollup = match draft.finish(&types, &view.columns, every, store, time, loaded.time_kind(), loaded.parent.time_unit()) {
        Ok(rollup) => rollup,
        Err(e) => return Ok(Err(refused(e))),
    };
    let mut kept = Vec::new();
    if rollup.has_groups() {
        match types_of(database, &rollup.grouped(&rollup.source, (None, None))).await? {
            Ok(types) => kept = types,
            Err(e) => return Ok(Err(e)),
        }
    }
    if !rollup.distinct.is_empty() {
        rollup.types = kept[rollup.keys.len()..].to_vec();
        let types = match types_of(database, &rollup.distinct_asks()).await? {
            Ok(types) => types,
            Err(e) => return Ok(Err(e)),
        };
        for (read, ty) in rollup.distinct.iter_mut().zip(&types) {
            read.ty.clone_from(ty);
        }
        kept.extend(types);
    }
    let columns: Vec<String> = rollup.kept_columns().iter().zip(&kept).map(|(name, ty)| format!("{name} {ty}")).collect();
    let using = if cfg!(feature = "columnar") { " USING columnar" } else { "" };
    let make = format!("CREATE TABLE {} (part BIGINT, kept BOOLEAN, {}){using}", quote_ident(&rollup.store), columns.join(", "));
    let was = std::mem::replace(&mut state.system_catalog, true);
    let made = run_internal_ddl(database, state, &make).await;
    state.system_catalog = was;
    if let Err(e) = made? {
        return Ok(Err(engine(e)));
    }
    if let Err(e) = rollups::fence(database, &rollup) {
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

/// Aggregates partition `name` into the store of `view` ([`insert`]): read
/// with the rights of the view's owner, asked now, and written as the
/// engine's, on this node ([`run_here`]).
async fn fill(database: &Arc<Database>, own: &mut Own, view: &str, rollup: &Rollup, name: &str, from: i64, kept: bool) -> Result<(), Failure> {
    let was = policy_paths::enter_view_owner(database, &mut own.state, view).await.map_err(refused)?;
    let ran = match ask(database, &mut own.state, rollup).await {
        Ok(asked) => {
            own.state.fills = Some(rollup.store.clone());
            own.state.asked_rights = asked;
            let ran = run_here(database, own, &insert(rollup, name, from, kept)).await;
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

/// Whether the peers of this node are sent its statements, and run the jobs
/// too: the rows a store has of partitions there still are, each node keeps
/// for itself. Sent, they came beside those the other node had made, and a
/// view counted a partition twice. (A Raft group has one member's job, and
/// takes its writes whole.)
fn each_for_itself(database: &Arc<Database>) -> bool {
    #[cfg(feature = "sharding_raft")]
    if crate::core::shard::capture::active() {
        return false;
    }
    database.replication.is_active()
}

/// Runs `sql`, which is about this node's own rows ([`each_for_itself`]).
async fn run_here(database: &Arc<Database>, own: &mut Own, sql: &str) -> Result<(), Failure> {
    let ran = own.run(sql);
    if each_for_itself(database) { crate::replication::Replication::local_only(ran).await } else { ran.await }
}

/// [`keep`]'s last statements where each node drops the partition and tells
/// the others: all that is kept of its time is written anew, after the `DROP`,
/// whose row in the partition catalogue the second node waits for. Whoever is
/// last, the rows are there once.
async fn keep_for_all(database: &Arc<Database>, own: &mut Own, rollups: &[(&str, &Rollup)], names: &[String], from: i64) -> Result<(), Failure> {
    let stage = |at: usize| format!("rdb_kept_{at}");
    for (at, (view, r)) in rollups.iter().enumerate() {
        let before = format!("CREATE TEMP TABLE {} AS SELECT * FROM {} WHERE part = {from} AND kept", stage(at), quote_ident(&r.store));
        run_here(database, own, &before).await?;
        let staged = Rollup { store: stage(at), ..(*r).clone() };
        for name in names {
            fill(database, own, view, &staged, name, from, true).await?;
        }
    }
    drop_them(own, names).await?;
    for (at, (_, r)) in rollups.iter().enumerate() {
        let (store, columns) = (quote_ident(&r.store), r.kept_columns().join(", "));
        own.run(&format!("DELETE FROM {store} WHERE part = {from}")).await?;
        own.run(&format!("INSERT INTO {store} (part, kept, {columns}) SELECT part, kept, {columns} FROM {}", stage(at))).await?;
        run_here(database, own, &format!("DROP TABLE {}", stage(at))).await?;
    }
    Ok(())
}

async fn drop_them(own: &mut Own, names: &[String]) -> Result<(), Failure> {
    for name in names {
        own.run(&format!("DROP TABLE {}", quote_ident(name))).await?;
    }
    Ok(())
}

/// Drops partition `name` of `table` with its groups kept in `rollups`, in
/// one transaction of `own`, which the caller ends if this fails. With an
/// owner that policies hold, its whole stretch of time goes at once.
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
    let mut turns = Vec::new();
    for (_, r, _) in rollups {
        turns.push(making(database.id, &r.store).lock_owned().await);
    }
    // Looked up once no look can aggregate another one.
    let parent = dp::load(database, table, |key| field(&fields, key).and_then(Kind::of), None).await.map_err(engine)?;
    let partitions = parent.as_ref().and_then(rollups::partitions_of).unwrap_or_default();
    let Some((from, to)) = partitions.iter().find(|p| p.0 == name).map(|p| (p.1, p.2)) else { return Ok(()) };
    // The store's rows of a stretch do not say which of its partitions (one
    // for each `partition_by` bucket) they are of. Where they are kept as
    // they are, one that stayed would be read beside its own rows as soon as
    // it is not known any more that the store has them. The buckets are cut
    // at the same instants, so the others are past the retention too. (One
    // that ends later, should there be any, is not and stays.)
    let names: Vec<String> = match rollups.iter().any(|(_, _, held)| *held) {
        true => partitions.into_iter().filter(|p| p.1 == from && p.2 <= to).map(|p| p.0).collect(),
        false => vec![name.to_string()],
    };
    own.run("BEGIN").await?;
    for name in &names {
        own.run(&format!("LOCK TABLE {} IN ACCESS EXCLUSIVE MODE", quote_ident(name))).await?;
    }
    let mut anew = Vec::new();
    for (view, r, held) in rollups {
        // Not read again for an owner its policies hold (`refresh`): what
        // the store has of it stays as it is.
        if *held {
            log::warn!("analytics: \"{view}\" was not brought up to date with {name} before its retention: row-level security holds its owner");
            own.run(&format!("UPDATE {} SET kept = true WHERE part = {from} AND NOT kept", quote_ident(&r.store))).await?;
            continue;
        }
        // (An owner who may no longer read it ends this: the partition is
        // not dropped with rows the view has not taken.)
        if each_for_itself(database) {
            anew.push((view.as_str(), r));
            continue;
        }
        own.run(&forget(r, from)).await?;
        for name in &names {
            fill(database, own, view, r, name, from, true).await?;
        }
    }
    match anew.is_empty() {
        true => drop_them(own, &names).await?,
        false => keep_for_all(database, own, &anew, &names, from).await?,
    }
    // The store has no rows any more of the other partitions of its stretch
    // (`partition_by` buckets), unless all were kept as they are. Before the
    // COMMIT: until a look aggregates them they are read as they are.
    for (_, r, held) in rollups {
        if let Some(mut known) = database.views.rollups.get_mut(&r.store) {
            known.retain(|other, s| if *held { !names.contains(other) } else { s.from != from });
        }
    }
    own.run("COMMIT").await
}

/// Which partitions a look at a rollup aggregates, of those changed since
/// their rows were made.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Look {
    /// Each.
    All,
    /// Those left alone since the last look. The first look after a start
    /// takes each: until then every read of the view reads the whole source.
    Due,
    /// Between two of those, the ones the store has no rows of yet, whether
    /// they are written to or not.
    Early,
}

/// What a look did, and how many stretches of time it left without rows in
/// the store.
#[derive(Clone, Copy, Default)]
struct Looked {
    done: u64,
    left: usize,
}

/// Brings the store of `view` up to date: every partition changed since its
/// rows were made, or with `all` unset only those left alone since the last
/// call. The number of partitions aggregated.
pub(in crate::pgwire) async fn refresh(database: &Arc<Database>, view: &ViewDef, all: bool) -> Result<u64, Failure> {
    look(database, view, if all { Look::All } else { Look::Due }).await.map(|l| l.done)
}

async fn look(database: &Arc<Database>, view: &ViewDef, how: Look) -> Result<Looked, Failure> {
    /// The marks of the partitions at the last look, by database, store and
    /// name.
    static SEEN: LazyLock<std::sync::Mutex<HashMap<(u64, String, String), u64>>> = LazyLock::new(Default::default);
    /// The stores looked at since the start, by database.
    static LOOKED: LazyLock<std::sync::Mutex<std::collections::HashSet<(u64, String)>>> = LazyLock::new(Default::default);
    let Some(rollup) = &view.rollup else { return Ok(Looked::default()) };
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
    let Some(schema) = database.schema_view(&rollup.source) else { return Ok(Looked::default()) };
    let fields = visible_fields(schema.schema());
    drop(schema);
    let parent = dp::load(database, &rollup.source, |key| field(&fields, key).and_then(Kind::of), None).await.map_err(engine)?;
    let Some(partitions) = parent.as_ref().and_then(rollups::partitions_of) else { return Ok(Looked::default()) };
    let turn = making(database.id, &rollup.store);
    let _turn = turn.lock().await;
    let mut own = Own::new(database, ROLE);
    own.state.lock_timeout_ms = Some(WAIT_MS);
    let mut known = database.views.rollups.get(&rollup.store).map(|k| k.clone()).unwrap_or_default();
    let new = known.is_empty();
    // What is left of partitions that are gone, after a restart too.
    if known.is_empty() || known.keys().any(|name| !partitions.iter().any(|p| p.0 == *name)) {
        let there: Vec<String> = partitions.iter().map(|p| p.1.to_string()).collect();
        let among = if there.is_empty() { String::new() } else { format!(" AND part NOT IN ({})", there.join(", ")) };
        run_here(database, &mut own, &format!("DELETE FROM {} WHERE NOT kept{among}", quote_ident(&rollup.store))).await?;
        // The others of its stretch are aggregated again: its rows are theirs
        // too.
        let is_there = |name: &String| partitions.iter().any(|p| p.0 == *name);
        let less: Vec<i64> = known.iter().filter(|&(name, _)| !is_there(name)).map(|(_, s)| s.from).collect();
        known.retain(|name, s| is_there(name) && !less.contains(&s.from));
        if let Some(mut k) = database.views.rollups.get_mut(&rollup.store) {
            k.retain(|name, s| is_there(name) && !less.contains(&s.from));
        }
    }
    let first = LOOKED.lock().unwrap_or_else(|e| e.into_inner()).insert((database.id, rollup.store.clone())) && new;
    let mut looked = Looked::default();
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
        let missing = names.iter().any(|name| !known.contains_key(name));
        if how == Look::Early && !missing {
            continue;
        }
        let (mut settled, mut met) = (true, true);
        for name in &names {
            let Some(crate::core::database::relation::Relation::Plain(table)) = database.relation(name) else { continue };
            let mark = table.mark_unchanged();
            let seen = SEEN.lock().unwrap_or_else(|e| e.into_inner()).insert((database.id, rollup.store.clone(), name.clone()), mark);
            settled &= seen == Some(mark);
            met &= seen.is_some();
        }
        // One that is always written to is never settled: it gets its rows
        // once, and new ones only as often as the view asks for.
        let now = match how {
            Look::All => true,
            Look::Due => settled || first,
            Look::Early => met,
        };
        if !now {
            looked.left += missing as usize;
            continue;
        }
        match aggregate(database, &mut own, &view.name, rollup, &names, from).await {
            Ok(Some(marks)) => {
                for (name, mark) in names.into_iter().zip(marks) {
                    SEEN.lock().unwrap_or_else(|e| e.into_inner()).insert((database.id, rollup.store.clone(), name.clone()), mark);
                    database.views.rollups.entry(rollup.store.clone()).or_default().insert(name, at(mark));
                }
                looked.done += 1;
            }
            Ok(None) => looked.left += missing as usize,
            Err(e) => {
                own.rollback().await;
                return Err(e);
            }
        }
    }
    // Read by every reader of the view: in row groups at once, when there is
    // enough of it to matter.
    #[cfg(feature = "columnar")]
    if looked.done > 0
        && let Some(crate::core::database::relation::Relation::Plain(store)) = database.relation(&rollup.store)
        && store.schema.special.is_columnar()
    {
        let figures = crate::core::columnar::store::figures(&store).await.map_err(|e| engine(e.to_string()))?;
        if super::analytics::slots(database, &rollup.store).await.saturating_sub(figures.frozen_slots) > FEW_ROWS {
            crate::core::columnar::store::freeze(&store, true).await.map_err(|e| engine(e.to_string()))?;
        }
    }
    Ok(looked)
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
    // What the block this runs in wrote is not seen by a transaction of its
    // own, and does not hold its lock off either: both lock as one owner. The
    // rows without it were kept as the partition's, for good. Left without
    // rows it is read as it is, and the job takes it after the COMMIT.
    let written = crate::core::mvcc::owner::current().is_some_and(|o| {
        let locks = database.row_locks.table_locks();
        names.iter().any(|name| locks.holds(o.owner, &database.lock_key(name)).conflicts_with(TableMode::Share))
    });
    if written {
        return Ok(None);
    }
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
    run_here(database, own, &forget(rollup, from)).await?;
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

/// Looks made for a rollup before its next time, for the partitions the last
/// one left without rows. Few, as each may hold up a partition's writers for
/// [`WAIT_MS`].
const EARLY: u32 = 3;

/// The job's last look at a rollup whose time had come.
#[derive(Clone, Copy)]
struct Turned {
    at: i64,
    left: usize,
    early: u32,
}

/// The job's turn at the rollups: those whose time has come, and those with
/// partitions that have no rows in the store yet.
pub(super) async fn pass(database: &Arc<Database>) {
    if !database.has_table(views::VIEW_TABLE) {
        return;
    }
    static TURNED: LazyLock<std::sync::Mutex<HashMap<(u64, String), Turned>>> = LazyLock::new(Default::default);
    let Ok(all) = views::load(database, None, None).await else { return };
    for view in all {
        let Some(rollup) = &view.rollup else { continue };
        // (A replica or a restore brings the view and not the flag.)
        if let Err(e) = rollups::fence(database, rollup) {
            log::warn!("analytics: \"{}\": {e}", view.name);
        }
        // In a Raft group every member is sent what one adds up.
        #[cfg(feature = "sharding_raft")]
        if !crate::core::shard::members::does_upkeep() {
            continue;
        }
        let wait = every(rollup, 0) as i64 * 1_000_000;
        let key = (database.id, rollup.store.clone());
        let last = TURNED.lock().unwrap_or_else(|e| e.into_inner()).get(&key).copied();
        let started = std::time::Instant::now();
        let turned = match last {
            Some(last) if settings::now() - last.at < wait => {
                if last.left == 0 || last.early >= EARLY {
                    continue;
                }
                match look(database, &view, Look::Early).await {
                    // (Not noted: the view's next time stays what it was.)
                    Ok(looked) => Turned { left: looked.left, early: last.early + 1, ..last },
                    Err((_, message)) => {
                        log::warn!("analytics: the rollup job of \"{}\" failed: {message}", view.name);
                        Turned { early: last.early + 1, ..last }
                    }
                }
            }
            _ => {
                let looked = look(database, &view, Look::Due).await;
                let left = looked.as_ref().map_or(0, |l| l.left);
                note(database.id, &view.name, "rollup", started, looked.map(|l| l.done).map_err(|(_, m)| m));
                Turned { at: settings::now(), left, early: 0 }
            }
        };
        TURNED.lock().unwrap_or_else(|e| e.into_inner()).insert(key, turned);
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
