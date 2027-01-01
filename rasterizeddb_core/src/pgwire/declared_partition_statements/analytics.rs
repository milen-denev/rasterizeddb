//! An analytics table (`rql::analytics`) on the wire: its partitions made
//! when a row needs one, its management statements, and the background job
//! that drops what is past the retention age and writes settled partitions
//! whole into row groups.

use super::*;
use crate::core::mvcc::table_locks::LockOwner;
use crate::core::rql::analytics::{self, Held, Manage, Options, TimeUnit};
use crate::core::rql::privileges;
use crate::core::storage_providers::traits::StorageIO;
use std::collections::HashMap;
use std::sync::LazyLock;
use std::sync::atomic::{AtomicU64, Ordering};

/// How long an internal session waits for a lock on the table before its
/// caller, who may be what it waits for, makes the partition itself.
const WAIT_MS: u64 = 3_000;

pub(super) type Boxed<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

/// A session of the server's own, for what a statement does beside itself:
/// its work is committed whatever becomes of the statement.
pub(super) struct Own {
    database: Arc<Database>,
    pub(super) state: SessionState,
    /// Its statements lock under owners of their own, not under the owner
    /// of the statement it is run in (`owner::apart`): what they lock goes
    /// at its COMMIT. For what asks for nothing that statement holds.
    apart: bool,
}

impl Own {
    pub(super) fn new(database: &Arc<Database>, role: &str) -> Own {
        let mut state = SessionState::new(
            crate::core::database::catalog::DatabaseCatalog::single_unmanaged(database.clone()),
            database.name.clone(),
            AuthConfig::default(),
            Principal { name: role.to_string(), superuser: true, authenticated: true },
            ConnectionLimits::default(),
        );
        state.system_catalog = true;
        state.engines_job = true;
        state.lock_timeout_ms = Some(WAIT_MS);
        Own { database: database.clone(), state, apart: false }
    }

    /// Named, not `async`: a statement makes a partition by running one, and
    /// the compiler cannot see through a future that holds itself.
    pub(super) fn run<'a>(&'a mut self, sql: &'a str) -> Boxed<'a, Result<(), Failure>> {
        Box::pin(self.run_one(sql))
    }

    async fn run_one(&mut self, sql: &str) -> Result<(), Failure> {
        self.state.message_us = crate::core::statement_clock::wall_us();
        self.state.error_in_batch = false;
        let mut sink = std::io::Cursor::new(Vec::<u8>::new());
        let statement = Box::pin(execute_recorded(&self.database, &mut self.state, &mut sink, sql, &[], true, None));
        let ran = match self.apart {
            true => internal_run(crate::core::mvcc::owner::apart(statement)).await,
            false => internal_run(statement).await,
        };
        let failed = std::mem::replace(&mut self.state.statement_failed, false);
        ran.map_err(|e| engine(e.to_string()))?;
        if failed {
            let message = self.state.statement_error.take().unwrap_or_else(|| "statement failed".to_string());
            return Err(match self.state.statement_sqlstate.take() {
                Some(code) if code != "XX000" => (code, message),
                _ => engine(message),
            });
        }
        // (A `COMMIT` that failed: the session is left clean.)
        if let Some((code, message)) = crate::pgwire::view_statements::error_in(sink.get_ref()) {
            return Err(if code.is_empty() || code == "XX000" { engine(message) } else { (code, message) });
        }
        Ok(())
    }

    pub(super) async fn rollback(&mut self) {
        if self.state.transaction.is_some() {
            // Whatever stopped the statement it ran for does not stop this.
            let signal = crate::core::cancel::StatementCancel::disabled();
            let _ = crate::core::cancel::STATEMENT_CANCEL.scope(signal, self.run("ROLLBACK")).await;
        }
    }
}

/// One maker of a rollup store's rows at a time.
pub(super) fn making(database: u64, table: &str) -> StdArc<tokio::sync::Mutex<()>> {
    type Made = HashMap<(u64, String), StdArc<tokio::sync::Mutex<()>>>;
    static MAKING: LazyLock<std::sync::Mutex<Made>> = LazyLock::new(Default::default);
    MAKING.lock().unwrap_or_else(|e| e.into_inner()).entry((database, table.to_ascii_lowercase())).or_default().clone()
}

/// A statement's turn to make partitions of a table, given back when dropped.
struct Turn {
    database: Arc<Database>,
    held: Option<(LockOwner, String)>,
}

impl Turn {
    async fn take(database: &Arc<Database>, table: &str) -> Result<Turn, String> {
        let owner = crate::core::mvcc::owner::ensure();
        let name = format!("__rdb_making:{}", table.to_ascii_lowercase());
        database.lock_table(&name, owner, TableMode::AccessExclusive).await?;
        Ok(Turn { database: database.clone(), held: owner.map(|o| (o.owner, database.lock_key(&name).into_owned())) })
    }
}

impl Drop for Turn {
    fn drop(&mut self) {
        if let Some((owner, name)) = &self.held {
            self.database.row_locks.table_locks().release_mode(*owner, name, TableMode::AccessExclusive);
        }
    }
}

/// The role a partition of `table` belongs to: the table's owner.
async fn owner_of(database: &Arc<Database>, state: &SessionState, table: &str) -> String {
    let rows = privileges::load_shared(database, state.current_tx()).await.ok();
    rows.as_deref()
        .and_then(|rows| privileges::owner_of(rows, table))
        .map_or_else(|| state.principal.name.clone(), str::to_string)
}

/// The rows a table has written, its dead ones too.
pub(super) async fn slots(database: &Database, name: &str) -> u64 {
    match database.relation(name) {
        Some(crate::core::database::relation::Relation::Plain(table)) => match table.data() {
            Ok(data) => {
                data.io_pointers.get_len().await / crate::core::row::row_pointer::ROW_POINTER_RECORD_LEN as u64
            }
            Err(_) => 0,
        },
        _ => 0,
    }
}

/// The partitions of `parent` with the rows an automatic interval follows:
/// none are counted for a table whose interval was given.
async fn held(database: &Database, parent: &Parent) -> Vec<Held> {
    let automatic = parent.analytics.as_ref().is_some_and(|o| o.partition_interval.is_none());
    let mut out = Vec::with_capacity(parent.partitions.len());
    for p in &parent.partitions {
        if let Some((from, to)) = parent.stretch(p) {
            let rows = if automatic { rows_in(database, &p.name).await } else { 0 };
            out.push(Held { from, to, rows });
        }
    }
    out
}

/// The rows a partition has written. A column-only one has its rows in row
/// groups alone: by its row files it was as good as empty, and its table's
/// partitions grew longer however many rows they held.
pub(crate) async fn rows_in(database: &Database, name: &str) -> u64 {
    let in_files = slots(database, name).await;
    #[cfg(feature = "columnar")]
    if let Some(crate::core::database::relation::Relation::Plain(table)) = database.relation(name)
        && table.schema.special.is_column_only()
    {
        return match Box::pin(crate::core::columnar::store::figures(&table)).await {
            Ok(figures) => in_files + figures.rows,
            Err(e) => {
                log::warn!("analytics: the rows of {name} were not counted: {e}");
                in_files
            }
        };
    }
    in_files
}

/// The partitions a transaction's statements made beside it, which its
/// snapshot may not see: kept by the session, for its next statements.
#[derive(Default)]
pub(crate) struct Made {
    tx: Option<TxId>,
    partitions: Vec<(String, Partition)>,
}

impl Made {
    fn add(&mut self, tx: TxId, parent: &str, partition: Partition) {
        if self.tx != Some(tx) {
            self.tx = Some(tx);
            self.partitions.clear();
        }
        self.partitions.push((parent.to_ascii_lowercase(), partition));
    }
}

/// Adds to `parent`, as a transaction's snapshot reads it, the partitions
/// its own statements had made.
pub(super) fn with_made(database: &Database, state: &SessionState, parent: &mut Parent) {
    let Some(tx) = state.transaction.as_ref().map(|t| t.id) else { return };
    if parent.analytics.is_none() || state.analytics_made.tx != Some(tx) {
        return;
    }
    for (of, partition) in &state.analytics_made.partitions {
        if of.eq_ignore_ascii_case(&parent.name)
            && !parent.partitions.iter().any(|p| p.name == partition.name)
            && database.has_table(&partition.name)
        {
            parent.partitions.push(partition.clone());
        }
    }
    parent.partitions.sort_by(|a, b| a.name.cmp(&b.name));
}

/// Makes the partitions `keys` need and `loaded` does not have, and adds
/// them to it. Each is made and committed on its own, whatever becomes of
/// the statement, as a sequence's value is: two sessions writing the same
/// new week do not wait for each other's transaction. Inside the
/// transaction instead when it holds the table, or changed it.
/// Where a row of an analytics table goes: its bucket, in a table with
/// `partition_by`, and its instant.
type Spot = (Option<u32>, i64);

/// `Ok(None)` for a row without a time; refused, one whose number is no
/// instant in the table's `time_unit`.
fn spot_of(parent: &Parent, row: &[Option<Scalar>]) -> Result<Option<Spot>, Failure> {
    let at = match (row.last(), parent.time_unit()) {
        (Some(Some(Scalar::Instant(at))), None) => *at,
        (Some(Some(Scalar::Int(value))), Some(unit)) => unit.instant(*value).map_err(|(code, m)| refuse(code, m))?,
        _ => return Ok(None),
    };
    Ok(Some((parent.buckets().map(|n| dp::bucket_of(row.first().and_then(Option::as_ref), n)), at)))
}

/// Whether a partition of `parent` takes the rows of `spot`.
fn has(parent: &Parent, spot: Spot) -> bool {
    let at = Some(analytics::key_at(parent.time_unit(), spot.1));
    let key = match spot.0 {
        Some(bucket) => vec![Some(Scalar::Int(bucket as i128)), at],
        None => vec![at],
    };
    parent.partitions.iter().any(|p| p.bound.takes(&key))
}

/// The stretch of time of a new partition for `at`: the one another bucket's
/// partition has there, so every bucket is cut at the same instants, or
/// what [`analytics::place`] finds.
fn stretch_for(options: &Options, kind: Kind, known: &[Held], at: i64) -> Result<(i64, i64), Failure> {
    if let Some(h) = known.iter().find(|h| h.from <= at && at < h.to) {
        return Ok((h.from, h.to));
    }
    analytics::place(options, kind, known, at).map_err(|(code, m)| refuse(code, m))
}

/// An end of a new partition as its statement has it: a number bare, as a
/// bound of a bigint column is written, an instant quoted.
fn end_text(kind: Kind, unit: Option<TimeUnit>, at: i64) -> String {
    let text = analytics::bound_text(kind, unit, at);
    if unit.is_some() { text } else { crate::auth::quote(&text) }
}

/// A new partition's name and the bound it is made with.
fn named(database: &Database, parent: &str, kind: Kind, unit: Option<TimeUnit>, spot: Spot, from: i64, to: i64) -> (String, String, Bound) {
    let [low, high] = [from, to].map(|v| end_text(kind, unit, v));
    let ends = |v: i64| Edge::Value(analytics::key_at(unit, v));
    match spot.0 {
        Some(bucket) => {
            let name = analytics::partition_name(&format!("{parent}_p{bucket}"), from, |n| database.has_table(n));
            let b = Edge::Value(Scalar::Int(bucket as i128));
            (
                name,
                format!("FOR VALUES FROM ({bucket}, {low}) TO ({bucket}, {high})"),
                Bound::Range { from: vec![b.clone(), ends(from)], to: vec![b, ends(to)] },
            )
        }
        None => (
            analytics::partition_name(parent, from, |n| database.has_table(n)),
            format!("FOR VALUES FROM ({low}) TO ({high})"),
            Bound::Range { from: vec![ends(from)], to: vec![ends(to)] },
        ),
    }
}

pub(super) fn make_missing<'a>(
    database: &'a Arc<Database>,
    state: &'a mut SessionState,
    loaded: &'a mut Loaded,
    keys: &'a [Vec<Option<Scalar>>],
) -> Boxed<'a, io::Result<Result<(), Failure>>> {
    Box::pin(crate::core::feature_gate::growing(make_them(database, state, loaded, keys)))
}

async fn make_them(
    database: &Arc<Database>,
    state: &mut SessionState,
    loaded: &mut Loaded,
    keys: &[Vec<Option<Scalar>>],
) -> io::Result<Result<(), Failure>> {
    let Some(options) = loaded.parent.analytics.clone() else { return Ok(Ok(())) };
    let spots: Result<Vec<Spot>, Failure> =
        keys.iter().filter(|row| loaded.parent.route(row).is_none()).filter_map(|row| spot_of(&loaded.parent, row).transpose()).collect();
    let mut missing = match spots {
        Ok(spots) => spots,
        Err(e) => return Ok(Err(e)),
    };
    if missing.is_empty() {
        return Ok(Ok(()));
    }
    missing.sort_unstable();
    missing.dedup();
    let name = loaded.parent.name.clone();
    let kind = loaded.time_kind();
    let fields = loaded.fields.clone();
    let key_kind = move |key: &str| field(&fields, key).and_then(Kind::of);
    let owner = owner_of(database, state, &name).await;
    let root = state.transaction.as_ref().map(|t| t.id);
    let held_by_us = crate::core::mvcc::owner::ensure().is_some_and(|o| {
        database.row_locks.table_locks().holds(o.owner, &database.lock_key(&name)).conflicts_with(TableMode::RowExclusive)
    });
    // Kept to the statement's or its block's end: no one alters the table,
    // or has it locked, while its partition is made.
    if let Err(e) = lock_parent(database, &name, TableMode::RowExclusive).await {
        return Ok(Err(e));
    }
    if !held_by_us {
        // One maker of partitions at a time for each table: a lock of the
        // lock manager's, so a wait for it is ended by a timeout, a cancel
        // or the deadlock check, as any other is.
        let turn = Turn::take(database, &name).await;
        let _turn = match turn {
            Ok(turn) => turn,
            Err(e) => return Ok(Err(engine(e))),
        };
        let mut own = Own::new(database, &owner);
        own.apart = true;
        own.state.parent_held = true;
        if root.is_none() {
            own.state.lock_timeout_ms = state.lock_timeout_ms;
        }
        let made = make_beside(database, &mut own, loaded, &options, kind, &key_kind, &missing).await;
        own.rollback().await;
        match made {
            Ok(Some(added)) => {
                for p in added {
                    #[cfg(feature = "columnar")]
                    if options.row_group_size.is_some()
                        && let Some(crate::core::database::relation::Relation::Plain(t)) = database.relation(&p.name)
                    {
                        crate::core::columnar::store::set_rows_most(&t, options.row_group_size);
                    }
                    if let Some(tx) = root {
                        state.analytics_made.add(tx, &name, p.clone());
                    }
                    loaded.parent.partitions.push(p);
                }
                loaded.parent.partitions.sort_by(|a, b| a.name.cmp(&b.name));
                return Ok(Ok(()));
            }
            // The table is not the committed one: this transaction made or
            // changed it.
            Ok(None) if root.is_some() => {}
            Ok(None) => return Ok(Err(refuse("40001", format!("the analytics table \"{name}\" changed while a row was written to it")))),
            // Something this block holds, or a cycle through it, is in the way.
            Err((code, _)) if matches!(code.as_str(), "55P03" | "40P01") && root.is_some() => {}
            Err(e) => return Ok(Err(e)),
        }
    }
    // In the statement's own transaction.
    while let Some(spot) = missing.first().copied() {
        let (from, to) = match stretch_for(&options, kind, &held(database, &loaded.parent).await, spot.1) {
            Ok(found) => found,
            Err(e) => return Ok(Err(e)),
        };
        let (partition, _, _) = named(database, &name, kind, options.time_unit, spot, from, to);
        // Another session's `CREATE` or `DROP` of that name may be waited
        // for, and the row have its partition then.
        let held_before = database.exclusive_held(&partition);
        if let Err(e) = lock_parent(database, &partition, TableMode::AccessExclusive).await {
            return Ok(Err(e));
        }
        *loaded = match load_now(database, state, &name).await {
            Ok(Some(again)) => again,
            Ok(None) => return Ok(Err(not_partitioned(database, &name))),
            Err(e) => return Ok(Err(e)),
        };
        missing.retain(|spot| !has(&loaded.parent, *spot));
        if missing.first() != Some(&spot) || database.has_table(&partition) {
            // The other's: its readers do not wait for this block.
            if !held_before && let Some(o) = crate::core::mvcc::owner::ensure() {
                database.row_locks.table_locks().release_mode(o.owner, &database.lock_key(&partition), TableMode::AccessExclusive);
            }
            continue;
        }
        let [low, high] = [from, to].map(|v| end_text(kind, options.time_unit, v));
        let side = |v: String| match spot.0 {
            Some(bucket) => vec![bucket.to_string(), v],
            None => vec![v],
        };
        let statement = Statement::CreatePartition {
            name: partition.clone(),
            if_not_exists: false,
            parent: name.clone(),
            bound: WrittenBound::Range { from: side(low), to: side(high) },
            method: None,
        };
        // The role may write the table without owning it.
        let was = std::mem::replace(&mut state.view_internal, true);
        let was_client = std::mem::replace(&mut state.client_text, false);
        let ran = Box::pin(run_statement_steps(database, state, statement)).await;
        state.view_internal = was;
        state.client_text = was_client;
        if let Err(e) = ran? {
            return Ok(Err(e));
        }
        let row = privileges::AclRow {
            relation: partition.clone(),
            grantee: owner.clone(),
            privilege: "OWNER".into(),
            grantor: owner.clone(),
            grantable: false,
        };
        if let Err(e) = privileges::put(database, &row, state.current_tx()).await {
            return Ok(Err(engine(e)));
        }
        if let Err(e) = privileges::mark_asked(database, &partition, &owner, state.current_tx()).await {
            return Ok(Err(engine(e)));
        }
        // As of now, as above: the partitions found there stay.
        *loaded = match load_now(database, state, &name).await {
            Ok(Some(again)) => again,
            Ok(None) => return Ok(Err(not_partitioned(database, &name))),
            Err(e) => return Ok(Err(e)),
        };
        missing.retain(|spot| !has(&loaded.parent, *spot));
    }
    Ok(Ok(()))
}

/// [`make_missing`]'s partitions in a transaction of `own`: those made, with
/// any another session made first. `None` when the committed table is not
/// the one `loaded` is.
async fn make_beside(
    database: &Arc<Database>,
    own: &mut Own,
    loaded: &Loaded,
    options: &Options,
    kind: Kind,
    key_kind: &(impl Fn(&str) -> Option<Kind> + Send + Sync),
    missing: &[Spot],
) -> Result<Option<Vec<Partition>>, Failure> {
    let name = &loaded.parent.name;
    let same = |committed: &Parent| committed.recipe == loaded.parent.recipe;
    let committed = dp::load(database, name, key_kind, None).await.map_err(engine)?;
    if !committed.is_some_and(|c| same(&c)) {
        return Ok(None);
    }
    own.run("BEGIN").await?;
    // The statement waits for that block until it ends, in the wait-for
    // graph too: whatever the block waits for, and that waits for the
    // statement, is a cycle.
    let waiter = crate::core::mvcc::owner::ensure().map(|o| o.owner.id());
    let _edge = waiter.zip(own.state.transaction.as_ref().map(|t| t.id)).map(|(waiter, made_in)| {
        database.row_locks.set_waiting(waiter, &[made_in]);
        database.row_locks.waiting_guard(waiter)
    });
    // The statement holds ROW EXCLUSIVE on the table (`lock_parent`), so its
    // recipe is not changed under this. Not asked for again here: behind an
    // ACCESS EXCLUSIVE that waits for the statement, it would never come.
    let Some(mut parent) = dp::load(database, name, key_kind, None).await.map_err(engine)?.filter(same) else {
        return Ok(None);
    };
    // (A name that is no role's is a superuser's.)
    let rows = privileges::load_shared(database, None).await.map_err(engine)?;
    let plain_owner = match privileges::owner_of(&rows, name) {
        Some(owner) => crate::auth::lookup_role_in(database, owner, None).await.filter(|role| !role.is_superuser),
        None => None,
    };
    let mut known = held(database, &parent).await;
    let mut made = Vec::new();
    for &spot in missing {
        if has(&parent, spot) {
            continue;
        }
        let (from, to) = stretch_for(options, kind, &known, spot.1)?;
        let (partition, written, bound) = named(database, name, kind, options.time_unit, spot, from, to);
        // As the table's owner, no superuser unless it is one: its DEFAULTs
        // and CHECKs are read as they are declared, and the functions in them.
        let job = own.state.principal.clone();
        if let Some(owner) = &plain_owner {
            own.state.principal = Principal { name: owner.name.clone(), superuser: false, authenticated: true };
        }
        let ran = own.run(&format!("CREATE TABLE {} PARTITION OF {} {written}", quote_ident(&partition), quote_ident(name))).await;
        own.state.principal = job;
        ran?;
        known.push(Held { from, to, rows: 0 });
        parent.partitions.push(Partition { name: partition.clone(), bound, written });
        made.push(partition);
    }
    own.run("COMMIT").await?;
    if !made.is_empty() {
        log::debug!("analytics: made {} of \"{name}\"", made.join(", "));
    }
    Ok(Some(parent.partitions.into_iter().filter(|p| !loaded.parent.partitions.iter().any(|q| q.name == p.name)).collect()))
}

// ---------------------------------------------------------------------------
// Management
// ---------------------------------------------------------------------------

/// The partitions of `parent` whose newest possible row is before `cutoff`.
fn before(parent: &Parent, cutoff: i64) -> Vec<&Partition> {
    parent.partitions.iter().filter(|p| parent.stretch(p).is_some_and(|(_, to)| to <= cutoff)).collect()
}

/// `ALTER TABLE t DROP PARTITIONS OLDER THAN '…'` as the `DROP TABLE` of
/// those partitions; `None` when it is not one, or there is none to drop.
pub(super) async fn as_drop(database: &Arc<Database>, state: &SessionState, stmt: &str) -> Option<String> {
    if !crate::core::sql_scan::contains_ignore_ascii_case(stmt, b"PARTITIONS") {
        return None;
    }
    let Ok(Manage::DropOlder { table, age }) = analytics::manage(stmt)? else { return None };
    if !dp::may_name_a_parent(database, stmt).await || read_only(state) {
        return None;
    }
    let loaded = load(database, state, &table).await.ok()??;
    let names: Vec<String> =
        before(&loaded.parent, analytics::older_than(analytics::now(), &age)?).iter().map(|p| permanent(state, &p.name)).collect();
    (!names.is_empty()).then(|| format!("DROP TABLE {}", names.join(", ")))
}

/// The management statements of a partitioned table. `Ok(None)`: `stmt` is
/// not one, or not of a table this is for.
pub(super) async fn manage<S>(database: &Arc<Database>, state: &mut SessionState, stream: &mut S, stmt: &str) -> io::Result<Option<()>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let Some(parsed) = analytics::manage(stmt) else { return Ok(None) };
    let statement = match parsed {
        Ok(statement) => statement,
        Err((code, message)) => return fail_statement(state, stream, code, &message).await.map(Some),
    };
    let loaded = match load(database, state, statement.table()).await {
        Ok(Some(loaded)) => loaded,
        Ok(None) => return Ok(None),
        Err((code, message)) => return fail_statement(state, stream, &code, &message).await.map(Some),
    };
    let settings = matches!(statement, Manage::Set { .. } | Manage::Reset { .. });
    if settings && loaded.parent.analytics.is_none() {
        return Ok(None);
    }
    let mut refusal = read_only(state).then(|| refuse("25006", read_only_message("ALTER TABLE")));
    if refusal.is_none() {
        refusal = owner_refusal(database, state, &loaded.parent.name).await;
    }
    if refusal.is_none() && !settings && !(matches!(loaded.kinds.as_slice(), [Kind::Date | Kind::Timestamp | Kind::TimestampTz])
            || loaded.parent.buckets().is_some()
            || loaded.parent.time_unit().is_some())
    {
        refusal = Some(refuse("42809", format!("\"{}\" is not partitioned by one time column", loaded.parent.name)));
    }
    if let Some((code, message)) = refusal {
        return fail_statement(state, stream, &code, &message).await.map(Some);
    }
    let done = match statement {
        Manage::Set { pairs, .. } => store(database, state, &loaded, pairs).await,
        Manage::Reset { names, .. } => store(database, state, &loaded, names.into_iter().map(|n| (n, None)).collect()).await,
        // Every partition is younger: the rest went to `as_drop`.
        Manage::DropOlder { .. } => {
            crate::core::notice::push("NOTICE", "00000", format!("\"{}\" has no partition that old", loaded.parent.name));
            Ok(())
        }
        Manage::ConvertOlder { age, .. } => {
            let cutoff = analytics::older_than(analytics::now(), &age).unwrap_or(i64::MIN);
            convert(database, &before(&loaded.parent, cutoff)).await
        }
    };
    match done {
        Ok(()) => send_command_complete(stream, "ALTER TABLE").await,
        Err((code, message)) => fail_statement(state, stream, &code, &message).await,
    }
    .map(Some)
}

async fn store(database: &Arc<Database>, state: &SessionState, loaded: &Loaded, pairs: Vec<(String, Option<String>)>) -> Result<(), Failure> {
    let mut options = loaded.parent.analytics.clone().unwrap_or_default();
    for (name, value) in &pairs {
        options.set(name, value.as_deref()).map_err(|(code, m)| refuse(code, m))?;
    }
    // (Only when this statement sets it: any other setting of a table that
    // has it already may still be changed.)
    if pairs.iter().any(|(name, value)| name == "column_only_after" && value.is_some()) {
        if let Some(e) = super::column_only_refusal(&options, &loaded.schema, &loaded.parent.name) {
            return Err(e);
        }
    }
    // Refused now, not at the next row that needs a partition.
    analytics::place(&options, loaded.time_kind(), &[], 0).map_err(|(code, m)| refuse(code, m))?;
    dp::store_analytics(database, &loaded.parent.name, &options, state.current_tx()).await.map_err(engine)
}

/// Writes every settled row of `partitions` into row groups.
async fn convert(database: &Arc<Database>, partitions: &[&Partition]) -> Result<(), Failure> {
    #[cfg(feature = "columnar")]
    for p in partitions {
        let Some(crate::core::database::relation::Relation::Plain(table)) = database.relation(&p.name) else { continue };
        if !table.schema.special.is_columnar() {
            return Err(refuse("0A000", format!("partition \"{}\" is a row table: converting one to columns is not supported yet", p.name)));
        }
        crate::core::columnar::store::freeze(&table, true).await.map_err(|e| engine(e.to_string()))?;
    }
    #[cfg(not(feature = "columnar"))]
    let _ = (database, partitions);
    Ok(())
}

// ---------------------------------------------------------------------------
// The background job
// ---------------------------------------------------------------------------

/// Seconds between two passes over the analytics tables (`analytics.job_secs`);
/// 0: none. What a pass costs a database without one is a look for the
/// partition catalogue.
pub static JOB_SECS: AtomicU64 = AtomicU64::new(60);

/// Seconds from the start of the server to the first pass.
const FIRST_SECS: u64 = 5;

/// What a job last did to a table.
#[derive(Debug, Clone, Default)]
pub struct Ran {
    /// Microseconds since the epoch.
    pub at: i64,
    pub took_ms: u64,
    /// How many partitions it dropped or froze.
    pub partitions: u64,
    pub error: Option<String>,
}

type Log = HashMap<(u64, String, &'static str), Ran>;
static RAN: LazyLock<std::sync::Mutex<Log>> = LazyLock::new(Default::default);

/// The jobs of `database`'s analytics tables and when each last ran.
pub fn ran(database: u64, table: &str, job: &'static str) -> Option<Ran> {
    RAN.lock().unwrap_or_else(|e| e.into_inner()).get(&(database, table.to_string(), job)).cloned()
}

pub(super) fn note(database: u64, table: &str, job: &'static str, started: std::time::Instant, done: Result<u64, String>) {
    let (partitions, error) = match done {
        Ok(n) => (n, None),
        Err(e) => {
            log::warn!("analytics: the {job} job of \"{table}\" failed: {e}");
            (0, Some(e))
        }
    };
    said(database, table, job, started, partitions, error);
}

/// [`note`] of a run that is no failure and has something to say.
pub(super) fn said(database: u64, table: &str, job: &'static str, started: std::time::Instant, partitions: u64, error: Option<String>) {
    let ran = Ran { at: analytics::now(), took_ms: started.elapsed().as_millis() as u64, partitions, error };
    RAN.lock().unwrap_or_else(|e| e.into_inner()).insert((database, table.to_string(), job), ran);
}

/// Starts the job over every database of a catalogue, for as long as the
/// catalogue is there.
pub fn spawn<M>(databases: std::sync::Weak<M>, all: fn(&M) -> Vec<Arc<Database>>)
where
    M: Send + Sync + 'static,
{
    let Ok(handle) = tokio::runtime::Handle::try_current() else { return };
    handle.spawn(async move {
        // A partition's slots when it was last frozen: an unchanged one is
        // left alone.
        let mut frozen: HashMap<(u64, String), (u64, bool)> = HashMap::new();
        let mut since = std::time::Instant::now();
        // The first pass soon after the start: a continuous view has no rows
        // it may use until then, and reads its whole source.
        let mut first = true;
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            if databases.strong_count() == 0 {
                return;
            }
            let secs = JOB_SECS.load(Ordering::Relaxed);
            if secs == 0 || since.elapsed().as_secs() < if first { secs.min(FIRST_SECS) } else { secs } {
                continue;
            }
            let Some(map) = databases.upgrade() else { return };
            let mine = all(&map);
            drop(map);
            for database in mine {
                pass(&database, &mut frozen).await;
            }
            first = false;
            since = std::time::Instant::now();
        }
    });
}

/// One pass of the jobs over `database`, now.
#[cfg(test)]
pub(crate) async fn pass_now(database: &Arc<Database>) {
    pass(database, &mut HashMap::new()).await;
}

async fn pass(database: &Arc<Database>, frozen: &mut HashMap<(u64, String), (u64, bool)>) {
    rollups::pass(database).await;
    #[cfg(feature = "columnar")]
    settling::pass(database).await;
    let Ok(tables) = dp::analytics_tables(database).await else { return };
    // What changes the table itself is one member's of a Raft group; what
    // follows from where a member keeps its rows is each one's.
    #[cfg(feature = "sharding_raft")]
    let upkeep = crate::core::shard::members::does_upkeep();
    #[cfg(not(feature = "sharding_raft"))]
    let upkeep = true;
    for table in tables {
        let Some(view) = database.schema_view(&table) else { continue };
        let fields = visible_fields(view.schema());
        drop(view);
        let Ok(Some(parent)) = dp::load(database, &table, |key| field(&fields, key).and_then(Kind::of), None).await else { continue };
        let Some(options) = parent.analytics.clone() else { continue };
        // (A replica or a restore brings the table and not the flag.)
        if let Err(e) = dp::fence_time_unit(database, Some(&options)) {
            log::warn!("analytics: \"{table}\": {e}");
        }
        let now = analytics::now();
        let mut dropped: Vec<String> = Vec::new();
        if let Some(cutoff) = options.retained_from(now).filter(|_| upkeep) {
            dropped = before(&parent, cutoff).iter().map(|p| p.name.clone()).collect();
            let started = std::time::Instant::now();
            let done = retire(database, &table, &dropped).await;
            note(database.id, &table, "retention", started, done.map(|()| dropped.len() as u64).map_err(|(_, m)| m));
        }
        #[cfg(feature = "columnar")]
        {
            let cutoff = options.columnar_before(now);
            let started = std::time::Instant::now();
            let mut count = 0;
            let mut failed = None;
            for p in parent.partitions.iter().filter(|p| !dropped.contains(&p.name)) {
                let Some(crate::core::database::relation::Relation::Plain(t)) = database.relation(&p.name) else { continue };
                if !t.schema.special.is_columnar() {
                    continue;
                }
                crate::core::columnar::store::set_rows_most(&t, options.row_group_size);
                let whole = parent.stretch(p).is_some_and(|(_, to)| to <= cutoff);
                let state = (slots(database, &p.name).await, whole);
                let key = (database.id, p.name.clone());
                if frozen.get(&key) == Some(&state) {
                    continue;
                }
                match crate::core::columnar::store::freeze(&t, whole).await {
                    Ok(done) => {
                        count += (done.groups > 0) as u64;
                        // Rows not settled yet are looked at again.
                        if done.frozen_slots + if whole { 0 } else { 122_880 } >= state.0 {
                            frozen.insert(key, state);
                        }
                    }
                    Err(e) => failed = Some(format!("{}: {e}", p.name)),
                }
            }
            note(database.id, &table, "columnar", started, failed.map_or(Ok(count), Err));
            // The partitions old enough to keep no row copy.
            if let Some(cutoff) = options.column_only_before(now) {
                let started = std::time::Instant::now();
                let mut count = 0;
                let mut failed = None;
                for p in parent.partitions.iter().filter(|p| !dropped.contains(&p.name)) {
                    let Some(crate::core::database::relation::Relation::Plain(t)) = database.relation(&p.name) else { continue };
                    if t.schema.special.is_column_only() {
                        // Rows that came late wait in its row files.
                        if crate::core::columnar::store::waiting(&t).await.is_some() {
                            move_waiting_soon(database.clone(), p.name.clone());
                        }
                        crate::core::columnar::store::reclaim_soon(t.clone());
                        continue;
                    }
                    // (With no age to wait for, the ones made before the
                    // setting was written too.)
                    if !upkeep || !options.column_only_at_once() && !parent.stretch(p).is_some_and(|(_, to)| to <= cutoff) {
                        continue;
                    }
                    drop(t);
                    let mut own = Own::new(database, "rdb_analytics");
                    let ran = own.run(&format!("ALTER TABLE {} SET ACCESS METHOD column_only", quote_ident(&p.name))).await;
                    own.rollback().await;
                    match ran {
                        Ok(_) => {
                            count += 1;
                            log::info!("analytics: {} is column-only now, past the column_only_after of \"{table}\"", p.name);
                        }
                        Err((_, e)) => failed = Some(format!("{}: {e}", p.name)),
                    }
                }
                note(database.id, &table, "column_only", started, failed.map_or(Ok(count), Err));
            }
        }
        // The partitions old enough to live on the table's store.
        #[cfg(feature = "storage_pools")]
        if let Some((store, cutoff)) = options.stored_before(now).filter(|_| upkeep) {
            use crate::core::storage::TableBackend;
            let started = std::time::Instant::now();
            let mut count = 0;
            let mut failed = None;
            for p in parent.partitions.iter().filter(|p| !dropped.contains(&p.name)) {
                if !parent.stretch(p).is_some_and(|(_, to)| to <= cutoff) {
                    continue;
                }
                if matches!(database.storage.backend_of(&p.name), Some(TableBackend::KeyValue(on)) if on == store) {
                    continue;
                }
                let mut own = Own::new(database, "rdb_analytics");
                let ran = own.run(&format!("STORAGE MOVE TABLE {} TO 'kv:{store}'", quote_ident(&p.name))).await;
                own.rollback().await;
                match ran {
                    Ok(_) => {
                        count += 1;
                        log::info!("analytics: {} is on the store \"{store}\" now, past the store_after of \"{table}\"", p.name);
                    }
                    Err((_, e)) => failed = Some(format!("{}: {e}", p.name)),
                }
            }
            note(database.id, &table, "store", started, failed.map_or(Ok(count), Err));
        }
        #[cfg(not(feature = "columnar"))]
        let _ = (&dropped, &frozen);
    }
}

/// Drops `partitions` of `table`, as its owner, if no one is in the way for
/// long; the next pass tries again.
async fn retire(database: &Arc<Database>, table: &str, partitions: &[String]) -> Result<(), Failure> {
    if partitions.is_empty() {
        return Ok(());
    }
    let rows = privileges::load_shared(database, None).await.ok();
    let owner = rows.as_deref().and_then(|rows| privileges::owner_of(rows, table)).unwrap_or("rdb_analytics").to_string();
    let mut own = Own::new(database, &owner);
    // What a rollup has of them stays.
    let keeping = rollups::of(database, table).await?;
    for name in partitions {
        let ran = match keeping.is_empty() {
            true => own.run(&format!("DROP TABLE IF EXISTS {}", quote_ident(name))).await,
            false => rollups::keep(database, &mut own, &keeping, table, name).await,
        };
        own.rollback().await;
        ran?;
        log::info!("analytics: dropped {name}, past the retention of \"{table}\"");
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// The views
// ---------------------------------------------------------------------------

/// The columns of the `pg_rdb_*` views on analytics and columnar tables.
pub(crate) fn columns_of(view: &str) -> Option<&'static [(&'static str, crate::core::db_type::DbType)]> {
    use crate::core::db_type::DbType::{I64, STRING};
    Some(match view {
        // The analytics tables with their settings: `automatic` where none
        // was given, and for the interval what it comes to now.
        "pg_rdb_analytics_tables" => &[
            ("table_name", STRING),
            ("time_column", STRING),
            ("partition_interval", STRING),
            ("retention", STRING),
            ("columnar_after", STRING),
            ("partitions", I64),
            ("range_from", STRING),
            ("range_to", STRING),
            ("rows_in_columns", I64),
            ("rows_outside", I64),
            ("columnar_bytes", I64),
            ("total_bytes", I64),
            ("column_only_after", STRING),
            ("partition_by", STRING),
            ("buckets", I64),
            ("row_group_size", I64),
            ("store", STRING),
            ("store_after", STRING),
            ("time_unit", STRING),
        ],
        "pg_rdb_analytics_jobs" => &[
            ("table_name", STRING),
            ("job", STRING),
            ("every_seconds", I64),
            ("last_run", STRING),
            ("last_took_ms", I64),
            ("last_partitions", I64),
            ("last_error", STRING),
            ("next_run", STRING),
        ],
        // The settling tables. A held one came with a dump, and settles
        // nothing until its owner says so.
        "pg_rdb_settling_tables" => &[
            ("table_name", STRING),
            ("rule", STRING),
            ("settled_table", STRING),
            ("whole_view", STRING),
            ("rows_settled", I64),
            ("held", crate::core::db_type::DbType::BOOL),
            ("last_run", STRING),
            ("last_error", STRING),
        ],
        // Every partition of a partitioned table, and every columnar table
        // as its own one.
        "pg_rdb_columnar_partitions" => &[
            ("table_name", STRING),
            ("partition_name", STRING),
            ("range_from", STRING),
            ("range_to", STRING),
            ("storage", STRING),
            ("row_groups", I64),
            ("rows_in_columns", I64),
            ("rows_outside", I64),
            ("columnar_bytes", I64),
            ("total_bytes", I64),
        ],
        "pg_rdb_columnar_columns" => &[
            ("table_name", STRING),
            ("partition_name", STRING),
            ("column_name", STRING),
            ("encodings", STRING),
            ("nulls", I64),
            ("bytes", I64),
        ],
        _ => return None,
    })
}

/// A relation as the views count it.
pub(super) struct Counted {
    /// `row`, `columnar` or `column_only`.
    storage: &'static str,
    groups: u64,
    pub(super) rows: u64,
    /// The rows no row group has: a column-only table's that wait. A
    /// columnar table's are the row versions past its last group, dead ones too.
    pub(super) outside: u64,
    columnar_bytes: u64,
    total_bytes: u64,
    columns: Vec<(String, String, u64, u64)>,
}

pub(super) async fn counted(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> Result<Counted, String> {
    let (total_bytes, live, _) = crate::core::rql::catalog_views::relation_size(database, name).await?;
    let mut out = Counted { storage: "row", groups: 0, rows: 0, outside: live.max(0) as u64, columnar_bytes: 0, total_bytes, columns: Vec::new() };
    #[cfg(feature = "columnar")]
    if let Some(crate::core::database::relation::Relation::Plain(table)) = database.relation(name)
        && table.schema.special.is_columnar()
    {
        let visibility = table.visibility_for(tx.unwrap_or(crate::core::mvcc::transaction::FROZEN_TX));
        let figures = crate::core::columnar::store::figures_seen(&*table, &visibility).await.map_err(|e| e.to_string())?;
        out.storage = if table.schema.special.is_column_only() { "column_only" } else { "columnar" };
        out.groups = figures.groups;
        out.rows = figures.rows;
        out.outside = figures.outside;
        out.columnar_bytes = figures.bytes;
        for f in visible_fields(&table.schema) {
            if let Some(c) = figures.columns.get(&f.write_order) {
                let encodings: Vec<String> = c.encodings.iter().map(|(name, n)| format!("{name}: {n}")).collect();
                out.columns.push((f.name.clone(), encodings.join(", "), c.nulls, c.bytes));
            }
        }
    }
    Ok(out)
}

/// The rows of one of the views, over the tables `tx` sees.
pub(crate) async fn rows_of(
    view: &str,
    database: &Arc<Database>,
    tables: &[String],
    tx: Option<TxId>,
) -> Result<Vec<Vec<crate::core::rql::catalog_model::V>>, String> {
    use crate::core::rql::catalog_model::V;
    let n = |v: u64| V::I(v as i64);
    let t = |v: &str| V::T(v.to_string());
    let mut parents: Vec<(Parent, Kind)> = Vec::new();
    let names = if database.has_table(dp::PART_TABLE) { dp::parent_names(database, tx).await? } else { Vec::new() };
    for name in names {
        let Some(schema) = database.schema_view(&name) else { continue };
        let fields = visible_fields(schema.schema());
        drop(schema);
        if let Some(parent) = dp::load(database, &name, |key| field(&fields, key).and_then(Kind::of), tx).await? {
            // The time column: the key's last.
            let kind = parent.keys.last().and_then(|k| field(&fields, k)).and_then(Kind::of).unwrap_or(Kind::Text);
            parents.push((parent, kind));
        }
    }
    parents.sort_by(|(a, _), (b, _)| a.name.cmp(&b.name));
    let edge = |kind: Kind, p: &Partition| -> [V; 2] {
        let Bound::Range { from, to } = &p.bound else { return [V::T(p.written.clone()), V::N] };
        [from, to].map(|edge| {
            let each: Vec<String> = edge
                .iter()
                .map(|e| match e {
                    Edge::Min => "-infinity".to_string(),
                    Edge::Max => "infinity".to_string(),
                    Edge::Value(Scalar::Instant(at)) => analytics::printed(kind, *at),
                    Edge::Value(Scalar::Int(v)) => v.to_string(),
                    Edge::Value(Scalar::Text(v)) => v.clone(),
                    // (No analytics table's key.)
                    Edge::Value(_) => p.written.clone(),
                })
                .collect();
            V::T(each.join(", "))
        })
    };
    let mut out = Vec::new();
    match view {
        "pg_rdb_analytics_tables" => {
            for (parent, kind) in &parents {
                let Some(options) = &parent.analytics else { continue };
                let (mut rows, mut outside, mut columnar, mut total) = (0, 0, 0, 0);
                for p in &parent.partitions {
                    let c = counted(database, &p.name, tx).await?;
                    rows += c.rows;
                    outside += c.outside;
                    columnar += c.columnar_bytes;
                    total += c.total_bytes;
                }
                let held = held(database, parent).await;
                let automatic = || match analytics::automatic_interval(options, *kind, &held, analytics::now()) {
                    Some(now) => format!("automatic ({now})"),
                    None => "automatic".to_string(),
                };
                let ends = (held.iter().map(|h| h.from).min(), held.iter().map(|h| h.to).max());
                let at = |v: Option<i64>| v.map_or(V::N, |v| V::T(analytics::bound_text(*kind, options.time_unit, v)));
                out.push(vec![
                    t(&parent.name),
                    t(parent.keys.last().map_or("", String::as_str)),
                    V::T(options.partition_interval.clone().unwrap_or_else(automatic)),
                    options.retention.as_deref().map_or(V::N, t),
                    V::T(options.columnar_after.clone().unwrap_or_else(|| format!("automatic ({})", analytics::COLUMNAR_AFTER))),
                    n(parent.partitions.len() as u64),
                    at(ends.0),
                    at(ends.1),
                    n(rows),
                    n(outside),
                    n(columnar),
                    n(total),
                    options.column_only_after.as_deref().map_or(V::N, t),
                    parent.buckets().and_then(|_| parent.keys.first()).map_or(V::N, |k| t(k)),
                    parent.buckets().map_or(V::N, |b| n(b as u64)),
                    options.row_group_size.map_or(V::N, |r| n(r as u64)),
                    options.store.as_deref().map_or(V::N, t),
                    options.store_after.as_deref().map_or(V::N, t),
                    options.time_unit.map_or(V::N, |u| t(u.word())),
                ]);
            }
        }
        "pg_rdb_settling_tables" => {
            #[cfg(feature = "columnar")]
            out.extend(settling::shown(database, tx).await?);
        }
        "pg_rdb_analytics_jobs" => {
            let every = JOB_SECS.load(Ordering::Relaxed);
            #[allow(unused_mut)]
            let mut jobs: Vec<(String, u64, &'static str)> =
                rollups::listed(database, every, tx).await.into_iter().map(|(name, secs)| (name, secs, "rollup")).collect();
            #[cfg(feature = "columnar")]
            jobs.extend(settling::listed(database, tx).await.into_iter().map(|name| (name, every, "settle")));
            for (name, job_secs, job) in jobs {
                let ran = ran(database.id, &name, job);
                let shown = |at: i64| V::T(analytics::printed(Kind::TimestampTz, at / 1_000_000 * 1_000_000));
                out.push(vec![
                    t(&name),
                    t(job),
                    n(job_secs),
                    ran.as_ref().map_or(V::N, |r| shown(r.at)),
                    ran.as_ref().map_or(V::N, |r| n(r.took_ms)),
                    ran.as_ref().map_or(V::N, |r| n(r.partitions)),
                    ran.as_ref().and_then(|r| r.error.as_deref()).map_or(V::N, t),
                    match &ran {
                        Some(r) if every > 0 => shown(r.at + job_secs as i64 * 1_000_000),
                        _ => V::N,
                    },
                ]);
            }
            for (parent, _) in &parents {
                let Some(options) = &parent.analytics else { continue };
                for job in ["retention", "columnar", "column_only", "store"] {
                    if job == "retention" && options.retention.is_none()
                        || job == "column_only" && options.column_only_after.is_none()
                        || job == "store" && options.stored_before(0).is_none()
                    {
                        continue;
                    }
                    let ran = ran(database.id, &parent.name, job);
                    let shown = |at: i64| V::T(analytics::printed(Kind::TimestampTz, at / 1_000_000 * 1_000_000));
                    out.push(vec![
                        t(&parent.name),
                        t(job),
                        n(every),
                        ran.as_ref().map_or(V::N, |r| shown(r.at)),
                        ran.as_ref().map_or(V::N, |r| n(r.took_ms)),
                        ran.as_ref().map_or(V::N, |r| n(r.partitions)),
                        ran.as_ref().and_then(|r| r.error.as_deref()).map_or(V::N, t),
                        match &ran {
                            Some(r) if every > 0 => shown(r.at + every as i64 * 1_000_000),
                            _ => V::N,
                        },
                    ]);
                }
            }
        }
        _ => {
            // Each table with the relations its rows are in.
            let mut parts: Vec<(String, String, [V; 2])> = Vec::new();
            for (parent, kind) in &parents {
                for p in &parent.partitions {
                    parts.push((parent.name.clone(), p.name.clone(), edge(*kind, p)));
                }
            }
            for name in tables {
                let in_parent = parents.iter().any(|(p, _)| p.name.eq_ignore_ascii_case(name))
                    || parts.iter().any(|(_, p, _)| p.eq_ignore_ascii_case(name));
                let columnar = database.schema_view(name).is_some_and(|v| v.schema().special.is_columnar());
                if columnar && !in_parent {
                    parts.push((name.clone(), name.clone(), [V::N, V::N]));
                }
            }
            for (table, partition, [from, to]) in parts {
                let c = counted(database, &partition, tx).await?;
                if view == "pg_rdb_columnar_columns" {
                    for (column, encodings, nulls, bytes) in c.columns {
                        out.push(vec![t(&table), t(&partition), V::T(column), V::T(encodings), n(nulls), n(bytes)]);
                    }
                    continue;
                }
                out.push(vec![
                    t(&table),
                    t(&partition),
                    from,
                    to,
                    t(c.storage),
                    n(c.groups),
                    n(c.rows),
                    n(c.outside),
                    n(c.columnar_bytes),
                    n(c.total_bytes),
                ]);
            }
        }
    }
    // What a job failed with may name a value of a row: the table's owner's
    // to read, and a superuser's.
    if let Some(at) = columns_of(view).and_then(|columns| columns.iter().position(|(name, _)| *name == "last_error"))
        && out.iter().any(|row| !matches!(row[at], V::N))
        && let Some(who) = crate::core::cancel::reader().filter(|who| !who.superuser)
    {
        let rights = crate::core::rql::privileges::load_shared(database, tx).await?;
        for row in &mut out {
            if !matches!(&row[0], V::T(table) if crate::core::rql::privileges::owns(&rights, &who.user, table)) {
                row[at] = V::N;
            }
        }
    }
    // How many NULLs a column holds, and how its values are stored, are told
    // to who may read the column, and to nobody policies hold on the table,
    // as PostgreSQL's `pg_stats` tells them.
    if view == "pg_rdb_columnar_columns"
        && !out.is_empty()
        && let Some(who) = crate::core::cancel::reader().filter(|who| !who.superuser)
    {
        use crate::core::rql::{policies, privileges};
        let rights = privileges::load_shared(database, tx).await?;
        let above = policies::all_parents(database, tx).await?;
        // Of the partition last seen, whose columns stand together: its
        // name, whether all of it may be read, and the columns that may.
        let mut last: Option<(String, bool, Vec<String>)> = None;
        for row in &mut out {
            let [V::T(table), V::T(partition), V::T(column), encodings, nulls, _] = row.as_mut_slice() else { continue };
            if last.as_ref().is_none_or(|(name, ..)| *name != *partition) {
                let held = policies::holds(&rights, &above, &who.user, partition) || policies::holds(&rights, &above, &who.user, table);
                let names = [table.as_str(), partition.as_str()];
                let whole = !held && names.iter().any(|name| privileges::allows(&rights, &who.user, name, "SELECT"));
                let some = match held || whole {
                    true => Vec::new(),
                    false => names.iter().flat_map(|name| privileges::granted_columns(&rights, &who.user, name, "SELECT")).collect(),
                };
                last = Some((partition.clone(), whole, some));
            }
            let readable = last.as_ref().is_some_and(|(_, whole, some)| *whole || some.iter().any(|c| c.eq_ignore_ascii_case(column)));
            if !readable {
                *encodings = V::N;
                *nulls = V::N;
            }
        }
    }
    Ok(out)
}

#[cfg(any(feature = "columnar", feature = "sharding_raft"))]
tokio::task_local! {
    static OF_A_PEER: ();
}

/// Whether the statement is one of a peer's that this node runs again in a
/// block of its own ([`alter_in_own_block`]): what it needs beside it comes
/// from there too, and was judged there.
#[cfg(feature = "columnar")]
pub(super) fn is_of_a_peer() -> bool {
    OF_A_PEER.try_with(|_| ()).is_ok()
}

/// Runs `sql`, an `ALTER TABLE` of a column-only table, or of several changes
/// in a Raft group, that no block of its session holds, in a block of the
/// server's own that commits: a failure or a crash puts the table's schema
/// back with its rows. Under the locks of the statement it is run for
/// (`owner::adopt_block`), which goes on to its peers as itself, and by that
/// statement's clock and zone, which go with it: a peer would have another
/// `now()` in the rows.
///
/// Named, not `async`, as [`Own::run`] is: the statement it runs is one that
/// may have asked for it.
#[cfg(any(feature = "columnar", feature = "sharding_raft"))]
pub(crate) fn alter_in_own_block<'a>(database: &'a Arc<Database>, sql: &'a str) -> Boxed<'a, Result<(), Failure>> {
    use crate::pgwire::view_statements::{open_own_block, run_resolved_ddl};
    let of_a_peer = crate::core::mvcc::owner::current().is_some_and(|o| o.kind == crate::core::mvcc::owner::OwnerKind::Replication);
    Box::pin(crate::replication::Replication::local_only(async move {
        // What it says is said by the statement it is run for.
        let _notices = crate::core::notice::hold();
        let mut own = Own::new(database, "rdb_analytics");
        // (It waits for the table as any statement does.)
        own.state.lock_timeout_ms = None;
        let clock = crate::core::statement_clock::current();
        if let Some(clock) = clock {
            own.state.message_us = clock.statement_us;
            own.state.zone = clock.zone;
            own.state.startup_settings.4 = Some(clock.zone);
        }
        open_own_block(database, &mut own.state).await.map_err(|e| engine(e.to_string()))?.map_err(engine)?;
        if let (Some(clock), Some(block)) = (clock, &mut own.state.transaction) {
            block.started_us = clock.transaction_us;
        }
        let run = run_resolved_ddl(database, &mut own.state, sql);
        let ran = if of_a_peer { Box::pin(OF_A_PEER.scope((), run)).await } else { Box::pin(run).await };
        let failure = match ran {
            Ok(Ok(_)) => None,
            Ok(Err(e)) => Some(e),
            Err(e) => Some(e.to_string()),
        };
        let ended = Box::pin(crate::pgwire::end_own_block(database, &mut own.state, failure.is_none())).await;
        match failure {
            Some(e) => Err(engine(e)),
            None => ended.map_err(|(code, e)| (code.to_string(), e)),
        }
    }))
}

/// Moves the rows that wait in column-only `table`'s row files into its row
/// groups, in the background and one move at a time for a table: a
/// transaction of the server's own, committed like any other. Asked for by
/// a query that found enough of them; a table asked about again within a few
/// seconds of a move that found nothing waits those out (its dead rows are
/// the compaction's to take away).
#[cfg(feature = "columnar")]
pub(crate) fn move_waiting_soon(database: Arc<Database>, table: String) {
    #[cfg(feature = "sharding_raft")]
    if !crate::core::shard::members::rows_may_move() {
        return;
    }
    static MOVING: LazyLock<std::sync::Mutex<HashMap<(u64, String), Option<std::time::Instant>>>> = LazyLock::new(Default::default);
    const REST: std::time::Duration = std::time::Duration::from_secs(5);
    let key = (database.id, table.clone());
    {
        let mut moving = MOVING.lock().unwrap_or_else(|e| e.into_inner());
        match moving.get(&key) {
            // Running now.
            Some(None) => return,
            Some(Some(at)) if at.elapsed() < REST => return,
            _ => {}
        }
        moving.insert(key.clone(), None);
    }
    tokio::spawn(async move {
        let moved = move_by_groups(&database, &table).await;
        let mut moving = MOVING.lock().unwrap_or_else(|e| e.into_inner());
        match moved {
            Ok(n) if n > 0 => {
                log::info!("columnar: moved {n} rows of {table} from its row files into row groups");
                moving.remove(&key);
            }
            Ok(_) => _ = moving.insert(key, Some(std::time::Instant::now())),
            Err((_, e)) => {
                log::warn!("columnar: the rows of {table} could not be moved into row groups: {e}");
                moving.insert(key, Some(std::time::Instant::now()));
            }
        }
    });
}

/// The rows waiting from which a move no longer needs the table to itself:
/// every query reads them one by one, and one idle transaction that has
/// written to the table would keep them there until it ends.
#[cfg(feature = "columnar")]
const PILED_UP: u64 = 1 << 18;

/// Moves the waiting rows of `table` a row group at a time, each in a
/// transaction of its own that holds the table in SHARE: writers wait for one
/// group at most, and no statement has a row in hand that changes its place.
/// The lock is asked for by trying. When it is not to be had, the rows wait
/// for another time, or, where there are many, are moved beside the writers.
#[cfg(feature = "columnar")]
async fn move_by_groups(database: &Arc<Database>, table: &str) -> Result<u64, Failure> {
    use crate::core::columnar::store;
    use crate::core::database::relation::Relation;
    let mut all = 0u64;
    let mut last = None;
    loop {
        let Some(Relation::Plain(target)) = database.relation(table) else { break };
        if !target.schema.special.is_column_only() {
            break;
        }
        // Before the lock, or every writer would wait with this one for a
        // merge that is still being made.
        let Some(mover) = store::rewrite::try_mover(&*target) else { break };
        let moved = move_one_group(database, table, &target, &mover).await?;
        drop(mover);
        match moved {
            Some((0, _)) => {
                last.get_or_insert(target);
                break;
            }
            Some((n, more)) => {
                all += n;
                last = Some(target);
                // Rows written since are the next query's to ask for. Under a
                // steady stream of small inserts this would otherwise go on
                // for ever, a few rows and a tiny group at a time.
                if !more {
                    break;
                }
            }
            None => {
                if store::waiting(&target).await.is_some_and(|slots| slots >= PILED_UP) {
                    return Ok(all + move_waiting(database, table).await?);
                }
                log::debug!("columnar: the rows of {table} wait in its row files while others write to it");
                last.get_or_insert(target);
                break;
            }
        }
    }
    if let Some(target) = last
        && all > 0
    {
        make_room(table, &target).await;
    }
    Ok(all)
}

/// [`move_by_groups`]' one step: how many rows were moved and whether more
/// wait, or `None` when the writers of the table did not let go of it.
#[cfg(feature = "columnar")]
async fn move_one_group(
    database: &Arc<Database>,
    table: &str,
    target: &rclite::Arc<crate::core::row::table::Table<crate::core::storage_providers::backend::DbStorageProvider>>,
    mover: &tokio::sync::OwnedMutexGuard<()>,
) -> Result<Option<(u64, bool)>, Failure> {
    use crate::core::mvcc::owner::{self, OwnerKind};
    let mut own = Own::new(database, "rdb_analytics");
    own.run("BEGIN").await?;
    let owner = own.state.current_tx().and_then(|tx| Some((tx, owner::LockOwner::block(tx)?)));
    let Some((tx, holder)) = owner else {
        own.rollback().await;
        return Err(engine("no transaction to move rows in".to_string()));
    };
    let _mover = crate::core::columnar::store::carried::Mover::new(database.id, tx);
    let mut held = false;
    let mut wait = std::time::Duration::from_millis(5);
    for _ in 0..8 {
        held = database.row_locks.table_locks().try_acquire(holder, table, TableMode::Share);
        if held || target.is_retired() {
            break;
        }
        tokio::time::sleep(wait).await;
        wait *= 2;
    }
    if !held {
        own.rollback().await;
        return Ok(None);
    }
    // (Another by this name now: the next look is at that one.)
    if target.is_retired() {
        own.rollback().await;
        return Ok(Some((0, false)));
    }
    let moved = owner::under(&database.transactions, tx, OwnerKind::Block, crate::core::columnar::store::move_group(&**target, tx, mover)).await;
    match moved {
        Ok((0, _)) => {
            own.rollback().await;
            Ok(Some((0, false)))
        }
        Ok(found) => match own.run("COMMIT").await {
            Ok(()) => Ok(Some(found)),
            Err(e) => {
                own.rollback().await;
                Err(e)
            }
        },
        Err(e) => {
            own.rollback().await;
            Err(engine(e.to_string()))
        }
    }
}

/// After rows of `target` were moved into row groups: those left behind are
/// dead to every snapshot that begins now, and the row files give their room
/// back, so that the next query does not read past them. The groups may be
/// small ones, which are put together.
#[cfg(feature = "columnar")]
async fn make_room(
    table: &str,
    target: &rclite::Arc<crate::core::row::table::Table<crate::core::storage_providers::backend::DbStorageProvider>>,
) {
    if let Err(e) = target.compact().await {
        log::debug!("columnar: the row files of {table} keep the room of the rows moved out of them for now: {e}");
    }
    crate::core::columnar::store::reclaim_soon(target.clone());
}

/// [`move_waiting_soon`], now, and all of them at once: how many rows were
/// moved. A move that meets another of the same rows is made again: it finds
/// them moved.
#[cfg(feature = "columnar")]
pub(crate) async fn move_waiting(database: &Arc<Database>, table: &str) -> Result<u64, Failure> {
    #[cfg(feature = "sharding_raft")]
    if !crate::core::shard::members::rows_may_move() {
        return Ok(0);
    }
    move_waiting_here(database, table).await
}

/// [`move_waiting`] whatever the other members of a Raft group run: for a
/// schema change that every one of them makes, too.
#[cfg(feature = "columnar")]
pub(crate) async fn move_waiting_here(database: &Arc<Database>, table: &str) -> Result<u64, Failure> {
    for wait in [5, 20, 60] {
        match move_waiting_once(database, table).await {
            Err((code, _)) if code == "40001" => tokio::time::sleep(std::time::Duration::from_millis(wait)).await,
            done => return done,
        }
    }
    move_waiting_once(database, table).await
}

#[cfg(feature = "columnar")]
async fn move_waiting_once(database: &Arc<Database>, table: &str) -> Result<u64, Failure> {
    use crate::core::mvcc::owner::{self, OwnerKind};
    let mut own = Own::new(database, "rdb_analytics");
    own.run("BEGIN").await?;
    let Some(tx) = own.state.current_tx() else {
        own.rollback().await;
        return Err(engine("no transaction to move rows in".to_string()));
    };
    let _mover = crate::core::columnar::store::carried::Mover::new(database.id, tx);
    let moved = owner::under(&database.transactions, tx, OwnerKind::Block, async {
        let found = Box::pin(database.relation_for(table, owner::current(), TableMode::RowExclusive)).await;
        let Ok(Some(crate::core::database::relation::Relation::Plain(target))) = found else { return Ok((0, None)) };
        let moved = crate::core::columnar::store::move_waiting(&target, tx).await.map_err(|e| e.to_string())?;
        Ok((moved, Some(target)))
    })
    .await;
    match moved {
        Ok((n, target)) if n > 0 => {
            if let Err(e) = own.run("COMMIT").await {
                own.rollback().await;
                return Err(e);
            }
            if let Some(target) = target {
                make_room(table, &target).await;
            }
            Ok(n)
        }
        Ok(_) => {
            own.rollback().await;
            Ok(0)
        }
        Err(e) => {
            own.rollback().await;
            Err(engine(e))
        }
    }
}
