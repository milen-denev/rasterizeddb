//! Declarative `RANGE` and `LIST` partitioning on the wire: the partition
//! statements, DDL on a parent carried to its partitions, and every other
//! statement that names a parent rewritten for the partitions it can reach
//! (`core::rql::declared_partitions` holds the catalogue, the bounds and the
//! routing).
//!
//! A statement reaches this module only when its text may name a parent
//! (`declared_partitions::may_name_a_parent`), so a database with none pays
//! one catalogue-bit test per statement.

// What is run here names tables by their own names: a temporary table of the
// session that has a partition's name, or the parent's, is not it.
use super::trigger_exec::{
    cast_of, decode, each_message, field, literal, query_resolved as query, query_resolved_as_caller as query_as_caller, quote_ident,
    visible_fields, wire_resolved_as_caller,
};
use super::view_statements::{open_own_block, run_resolved as run_internal, run_resolved_ddl as run_internal_ddl};
use super::*;
use crate::core::mvcc::Visibility;
use crate::core::mvcc::table_locks::TableMode;
use crate::core::row::schema::{SchemaField, TableSchema};
use crate::core::rql::declared_partitions::{
    self as dp, Bound, Edge, KeyConstraint, Kind, Parent, ParentDdl, Partition, Scalar, Statement, Strategy, WrittenBound,
};
use crate::core::rql::exclusion;
use crate::core::rql::executor::repeated::by_the_server;
use crate::core::rql::lock_set::{self, Tok};

pub(crate) mod analytics;
#[cfg(feature = "columnar")]
pub(crate) mod crdb;
mod attached;
mod each_alone;
pub(super) mod rollups;
#[cfg(feature = "columnar")]
pub(crate) mod settling;

type Failure = (String, String);

fn refuse(code: &str, message: impl Into<String>) -> Failure {
    (code.to_string(), message.into())
}

fn engine(message: String) -> Failure {
    (sqlstate_for(&message).to_string(), message)
}

/// The rows one multi-row `INSERT` of a fan-out carries at most.
const ROWS_PER_INSERT: usize = 256;

/// The expressions one `SELECT` computes at most, for key values.
const VALUES_PER_QUERY: usize = 200;

/// A parent with what its statements are planned from.
#[derive(Clone)]
struct Loaded {
    parent: Parent,
    /// How each key column's values compare, in the key's order.
    kinds: Vec<Kind>,
    /// Each key column's type, as a cast.
    casts: Vec<&'static str>,
    schema: TableSchema,
    fields: Vec<SchemaField>,
}

impl Loaded {
    fn partition_names(&self) -> Vec<String> {
        self.parent.partitions.iter().map(|p| p.name.clone()).collect()
    }

    /// Whether `column` is a generated one, as no new table's key is.
    fn generated_key(&self, column: &str) -> bool {
        self.schema.generated.iter().any(|g| !g.is_deleted && g.column.eq_ignore_ascii_case(column))
    }

    /// The key columns, quoted: what a condition over the partitions' own
    /// columns names.
    fn quoted_keys(&self) -> Vec<String> {
        self.parent.keys.iter().map(|k| quote_ident(k)).collect()
    }

    /// The condition of `partition`'s bound over its own columns. In a
    /// table with buckets the first key is a row's bucket, as the bounds
    /// name it.
    fn condition(&self, partition: &Partition) -> String {
        self.condition_over(partition, self.quoted_keys())
    }

    /// [`Self::condition`] over `keys`, the key columns as they are written.
    fn condition_over(&self, partition: &Partition, mut keys: Vec<String>) -> String {
        // A row is placed by its value's bytes, so the condition compares
        // them too (as under `COLLATE "C"`): a row the two disagreed on was
        // taken for one to be moved, and routed back to where it was.
        for (name, key) in self.parent.keys.iter().zip(&mut keys) {
            if !crate::core::rql::collation::of(name, &self.schema.fields).is_binary() {
                *key = format!("(CASE WHEN TRUE THEN {key} END)");
            }
        }
        if let Some(n) = self.parent.buckets() {
            keys[0] = format!("{}({}, {n})", crate::core::rql::analytics::BUCKET_FUNCTION, keys[0]);
        }
        self.parent.condition(partition, &keys, &self.bound_casts())
    }

    /// How each key column's value in a bound compares: as the column's do,
    /// but for a bucket's number.
    fn bound_kinds(&self) -> Vec<Kind> {
        let mut kinds = self.kinds.clone();
        if self.parent.buckets().is_some() {
            kinds[0] = Kind::Int;
        }
        kinds
    }

    fn bound_casts(&self) -> Vec<&'static str> {
        let mut casts = self.casts.clone();
        if self.parent.buckets().is_some() {
            casts[0] = "bigint";
        }
        casts
    }

    /// The kind of an analytics table's time column: the key's last.
    fn time_kind(&self) -> Kind {
        *self.kinds.last().expect("a parent has a key column")
    }
}

async fn load(database: &Arc<Database>, state: &SessionState, name: &str) -> Result<Option<Loaded>, Failure> {
    let mut loaded = load_in(database, name, state.current_tx()).await?;
    if let Some(loaded) = &mut loaded {
        analytics::with_made(database, state, &mut loaded.parent);
    }
    Ok(loaded)
}

/// [`load`] as the transaction `tx` sees it.
async fn load_in(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> Result<Option<Loaded>, Failure> {
    if !database.has_table(dp::PART_TABLE) {
        return Ok(None);
    }
    let Some(view) = database.schema_view(name) else {
        return Ok(None);
    };
    let schema = view.schema().clone();
    drop(view);
    let fields = visible_fields(&schema);
    let parent = dp::load(database, name, |key| field(&fields, key).and_then(Kind::of), tx).await.map_err(engine)?;
    Ok(parent.and_then(|parent| {
        let mut kinds = Vec::with_capacity(parent.keys.len());
        let mut casts = Vec::with_capacity(parent.keys.len());
        for key in &parent.keys {
            let column = field(&fields, key)?;
            let kind = Kind::of(column)?;
            casts.push(rounding_cast(column, &schema).or_else(|| cast_of(column)).unwrap_or(kind.cast()));
            kinds.push(kind);
        }
        Some(Loaded { parent, kinds, casts, schema, fields })
    }))
}

/// The cast of a key declared `numeric(p, s)`, `timestamp(p)` or `time(p)`:
/// a row is placed by its value as the column keeps it, rounded.
fn rounding_cast(column: &SchemaField, schema: &TableSchema) -> Option<&'static str> {
    use crate::core::rql::type_modifier::{TextTypmod, precision_of, scale_of};
    // One text a declared type, for as long as the server runs.
    static CASTS: parking_lot::Mutex<std::collections::BTreeSet<&'static str>> = parking_lot::Mutex::new(std::collections::BTreeSet::new());
    let cast = match (Kind::of(column)?, column.text_typmod()) {
        (Kind::Numeric, _) => {
            let precision = precision_of(&column.name, &schema.type_modifiers)?;
            format!("numeric({precision},{})", scale_of(&column.name, &schema.type_modifiers))
        }
        (kind @ (Kind::Timestamp | Kind::TimestampTz | Kind::Time), Some(TextTypmod::Precision(p))) if p < 6 => {
            format!("{}({p})", kind.cast())
        }
        _ => return None,
    };
    let mut casts = CASTS.lock();
    if let Some(known) = casts.get(cast.as_str()) {
        return Some(*known);
    }
    let cast: &'static str = cast.leak();
    casts.insert(cast);
    Some(cast)
}

/// Whether a column written with `cast` ([`rounding_cast`]) may keep another
/// value than `text`, which only the engine then reads.
fn may_round(cast: &str, text: &str) -> bool {
    cast.ends_with(')') && text.contains('.')
}

/// The partitions of a table, told apart by a row's key: what a row is in
/// where no partition is read or written by its name (`table_oids`).
pub(super) struct ByKey {
    loaded: Loaded,
}

/// `None` for a table whose partitions are made as its rows come: the one a
/// new row is in may not be there yet.
pub(super) async fn by_key(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> Result<Option<ByKey>, Failure> {
    let loaded = load_in(database, name, tx).await?;
    Ok(loaded.filter(|l| l.parent.time_unit().is_none() && !l.parent.partitions.is_empty()).map(|loaded| ByKey { loaded }))
}

impl ByKey {
    pub(super) fn is_key(&self, column: &str) -> bool {
        self.loaded.parent.keys.iter().any(|k| k.eq_ignore_ascii_case(column))
    }

    /// `value` of the partition that takes the row `label`.
    pub(super) fn case(&self, label: &str, value: impl Fn(&str) -> String) -> String {
        let mut text = "CASE".to_string();
        for partition in &self.loaded.parent.partitions {
            let keys = self.loaded.parent.keys.iter().map(|k| format!("{label}.{}", quote_ident(k))).collect();
            text.push_str(&format!(" WHEN {} THEN {}", self.loaded.condition_over(partition, keys), value(&partition.name)));
        }
        text.push_str(" END");
        text
    }
}

/// Whether the query `stmt` reads more than one partition of the table
/// `name`, by what its `WHERE` says when that table is all it reads.
pub(super) async fn reads_several(database: &Arc<Database>, stmt: &str, name: &str, tx: Option<TxId>) -> bool {
    let Ok(Some(loaded)) = load_in(database, name, tx).await else { return false };
    let reached = match lock_set::single_relation(stmt).filter(|s| s.name.eq_ignore_ascii_case(name)) {
        Some(s) => loaded.parent.reachable(&constraints(&loaded, &s.conjuncts)).len(),
        None => loaded.parent.partitions.len(),
    };
    reached > 1
}

/// What is committed now, with the session's own: the catalogue under a lock
/// that was waited for, in a `REPEATABLE READ` block too, whose snapshot is
/// from before the wait. PostgreSQL reads its catalogue so at every level.
fn as_of_now(database: &Arc<Database>, state: &SessionState) -> Option<Visibility> {
    let manager = &database.transactions;
    state.current_tx().map(|tx| Visibility::for_snapshot(manager.snapshot_now(tx), manager.clone()))
}

/// [`load`] under a lock of the parent ([`as_of_now`]).
async fn load_now(database: &Arc<Database>, state: &SessionState, name: &str) -> Result<Option<Loaded>, Failure> {
    crate::core::rql::statement_snapshot::under(as_of_now(database, state), load(database, state, name)).await
}

/// Takes ACCESS EXCLUSIVE on the parent `name` and then on its partitions,
/// and gives the parent as it is under them. In this order, as every reader
/// and writer locks: the partitions first, and a reader that held the parent
/// waited for one of them while this waited for the parent. And listed under
/// the parent's lock: a partition made while this waited is one of them.
async fn lock_with_partitions(database: &Arc<Database>, state: &SessionState, name: &str) -> Result<Loaded, Failure> {
    lock_parent(database, name, TableMode::AccessExclusive).await?;
    let owner = crate::core::mvcc::owner::ensure();
    for _ in 0..PLANS {
        let Some(loaded) = load_now(database, state, name).await? else {
            return Err(not_partitioned(database, name));
        };
        let locks: Vec<(String, TableMode)> =
            loaded.parent.partitions.iter().map(|p| (p.name.clone(), TableMode::AccessExclusive)).collect();
        database.tables_for(&locks, owner).await.map_err(engine)?;
        // A partition's own `DROP TABLE` does not lock the parent: when it is
        // done, the list is without it.
        let gone: Vec<(String, TableMode)> = locks.into_iter().filter(|(p, _)| !database.has_table(p)).collect();
        if gone.is_empty() {
            return Ok(loaded);
        }
        database.lock_names(&gone, owner).await.map_err(engine)?;
    }
    Err(refuse("40001", format!("the partitions of \"{name}\" were dropped while the statement waited; run it again")))
}

fn read_only(state: &SessionState) -> bool {
    state.transaction.as_ref().map(|t| t.read_only).unwrap_or(state.default_read_only)
}

/// Opens a block for a statement that runs several, unless one is open.
async fn begin_own(database: &Arc<Database>, state: &mut SessionState) -> io::Result<Result<bool, Failure>> {
    if state.transaction.is_some() {
        return Ok(Ok(false));
    }
    Ok(open_own_block(database, state).await?.map(|()| true).map_err(engine))
}

/// Whether `stmt` is an `UPDATE` or `DELETE` of a partitioned table that
/// reads a relation besides the rows it writes (a subquery's, a `FROM` or
/// `USING` table, the parent again, a function's), or a `WITH` with such a write beside
/// its others: run a partition at a time, all of it
/// has to read as of one moment, before any partition was written.
pub(super) async fn writes_a_parent_and_reads(database: &Arc<Database>, stmt: &str, tx: Option<TxId>) -> bool {
    let written = &stmt[after_with(stmt)..];
    let starts = |word: &str| crate::core::sql_scan::starts_with_keyword(written.trim_start(), word);
    let with = crate::core::rql::cte::has_with_clause(stmt);
    if !database.has_table(dp::PART_TABLE)
        || !(with || starts("UPDATE") || starts("DELETE"))
        || !dp::may_name_a_parent(database, stmt).await
    {
        return false;
    }
    if with && super::trigger_exec::parts_write_a_parent(database, stmt).is_some() {
        return true;
    }
    let refs = lock_set::relation_references(stmt);
    (starts("UPDATE") || starts("DELETE"))
        && refs.iter().any(|r| r.is_written() && database.declared_partitions.contains(&r.name))
        && (refs.len() > 1 || calls_one_that_reads(database, stmt, tx).await)
}

/// Whether `stmt` calls a function that reads a table as of the statement's
/// start: one that is not `VOLATILE`.
async fn calls_one_that_reads(database: &Arc<Database>, stmt: &str, tx: Option<TxId>) -> bool {
    use crate::core::rql::functions;
    for name in functions::called_routines(database, stmt) {
        let loaded = Box::pin(functions::load(database, Some(&name), tx)).await.unwrap_or_default();
        if loaded.iter().any(|r| r.volatility != 'v' && crate::core::sql_scan::contains_ignore_ascii_case(&r.body, b"from")) {
            return true;
        }
    }
    false
}

/// Takes `mode` on `name`, a parent, for the statement, as every statement
/// on it does before it reads which partitions there are: a `LOCK TABLE` of
/// the parent holds it off, and in one order (the parent, then partitions).
async fn lock_parent(database: &Arc<Database>, name: &str, mode: TableMode) -> Result<(), Failure> {
    database.lock_table(name, crate::core::mvcc::owner::ensure(), mode).await.map_err(engine)
}

/// Ends the block [`begin_own`] opened and answers the statement: `tag` and
/// what `out` holds, or the failure.
async fn finish<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    own_block: bool,
    result: Result<String, Failure>,
    out: &[u8],
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut result = result;
    if own_block {
        let _notices = crate::core::notice::hold();
        let ended = Box::pin(super::end_own_block(database, state, result.is_ok())).await;
        if result.is_ok()
            && let Err((code, message)) = ended
        {
            result = Err((code.to_string(), message));
        }
        // The caller replays the statement whole (`run_statement`), under
        // the owner it has: its own transaction, aborted here, may be it.
        if state.defer_conflict && matches!(&result, Err((code, _)) if code == "40001") {
            if let Some(owner) = crate::core::mvcc::owner::ensure() {
                crate::core::mvcc::owner::outlive_adopted(owner.owner.id());
            }
            state.deferred_conflict = true;
            state.statement_failed = true;
            return Ok(());
        }
    }
    match result {
        Ok(tag) => {
            stream.write_all(out).await?;
            send_command_complete(stream, &tag).await
        }
        Err((code, message)) => fail_statement(state, stream, &code, &message).await,
    }
}

/// Why `column_only_after` cannot be `table`'s: its partitions would be
/// column-only tables, from the first or once they are that old, and those
/// keep nothing that reads a row by its place. Accepted with an age, no
/// partition ever became one.
fn column_only_refusal(options: &crate::core::rql::analytics::Options, schema: &TableSchema, table: &str) -> Option<Failure> {
    options.column_only_after.as_ref()?;
    #[cfg(feature = "columnar")]
    let what = crate::core::rql::executor::column_only_obstacle(schema)?;
    #[cfg(not(feature = "columnar"))]
    let what = {
        let _ = schema;
        "this build"
    };
    Some(refuse(
        "0A000",
        format!(
            "\"column_only_after\" cannot be set for \"{table}\": {what} is not supported on a column-only table, which each of its \
             partitions would {} (\"columnar_after\" keeps the rows and their keys beside the columns)",
            if options.column_only_at_once() { "be" } else { "become" }
        ),
    ))
}

/// Runs `sql` as this session's own, with the parent rewrites off: a
/// statement this module wrote for a table by its own name.
async fn run_plain(database: &Arc<Database>, state: &mut SessionState, sql: &str, ddl: bool) -> io::Result<Result<String, Failure>> {
    let was = std::mem::replace(&mut state.partition_internal, true);
    let ran = if ddl { run_internal_ddl(database, state, sql).await } else { run_internal(database, state, sql).await };
    state.partition_internal = was;
    Ok(ran?.map_err(engine))
}

/// Runs `sql`, a part of the parent's own DDL, for a new partition: a
/// client's text, also where the analytics job makes the partition. What its
/// expressions read, and the functions they call, is asked of the table's
/// owner then: a function may have been replaced since the parent was made.
/// For a superuser's table, of the owners of the functions.
async fn run_recipe(database: &Arc<Database>, state: &mut SessionState, sql: &str) -> io::Result<Result<(), Failure>> {
    if state.engines_job {
        let refusal = match state.principal.may_administer() {
            true => Box::pin(privilege_statements::bodies_of_owners_refusal(database, state.current_tx(), sql)).await,
            false => Box::pin(privilege_statements::ddl_reads_refusal(database, state, true, sql)).await,
        };
        if let Some((code, message)) = refusal {
            return Ok(Err(refuse(code, message)));
        }
    }
    let was = std::mem::replace(&mut state.system_catalog, false);
    // (The job's still: a function it runs, runs as its owner.)
    let filled = std::mem::replace(&mut state.fills, state.engines_job.then(String::new));
    let ran = run_plain(database, state, sql, true).await;
    state.fills = filled;
    state.system_catalog = was;
    Ok(ran?.map(|_| ()))
}

// ---------------------------------------------------------------------------
// Key values
// ---------------------------------------------------------------------------

/// Whether a timestamp literal names its zone.
fn names_a_zone(text: &str) -> bool {
    let t = text.trim();
    t.ends_with(['Z', 'z']) || t.get(10..).is_some_and(|rest| rest.contains(['+', '-']))
}

/// The key value a plain literal's inside is, when that does not depend on
/// the session (its time zone) or on how the engine reads the text: `None`
/// asks the engine.
fn read_plain(kind: Kind, inner: &str) -> Option<Scalar> {
    match kind {
        Kind::TimestampTz if !names_a_zone(inner) => None,
        Kind::Timestamp if names_a_zone(inner) => None,
        Kind::Date if inner.trim().len() > 10 => None,
        _ => Scalar::parse(kind, inner),
    }
}

/// The instant a condition compares a `timestamp` or `timestamptz` key with,
/// for a literal read as `literal`'s type (its cast's, or the key's own).
/// A `timestamptz` key's literal with no zone is a wall clock of the
/// session's zone, as the engine reads it. `None` where the text's zone or
/// time of day would be dropped by the type, and where the key's own values
/// would be moved by the session's zone ([`wall_constraints`] reads those).
fn compared_instant(key: Kind, literal: Kind, inner: &str) -> Option<Scalar> {
    match literal {
        Kind::TimestampTz => {}
        Kind::Timestamp if !names_a_zone(inner) => {}
        Kind::Date if inner.trim().len() <= 10 => {}
        _ => return None,
    }
    let read = Scalar::parse(literal, inner)?;
    let zone = crate::core::session_zone::current();
    if zone.is_utc() {
        return Some(read);
    }
    match (key, literal, read) {
        (Kind::TimestampTz, Kind::TimestampTz, read) if names_a_zone(inner) => Some(read),
        (Kind::TimestampTz, _, Scalar::Instant(wall)) => Some(Scalar::Instant(zone.to_utc(wall))),
        (Kind::Timestamp, Kind::TimestampTz, _) => None,
        (_, _, read) => Some(read),
    }
}

/// What `op` with a `timestamptz` says of a `timestamp` key's own values in a
/// session whose zone is not UTC. The key's value is compared as the instant
/// it is in that zone, so near a change of offset the bound is the widest one
/// a matching value could have.
fn wall_constraints(at: usize, op: &'static str, us: i64) -> [Option<KeyConstraint>; 2] {
    let (least, greatest) = crate::core::session_zone::current().walls_of(us);
    let bound = |op, wall| Some((at, op, Scalar::Instant(wall)));
    match op {
        "=" if least == greatest => [bound("=", least), None],
        "=" => [bound(">=", least), bound("<=", greatest)],
        ">" | ">=" => [bound(op, least), None],
        "<" | "<=" => [bound(op, greatest), None],
        _ => [None, None],
    }
}

/// `expressions`, each cast to the type beside it, as the engine prints
/// them; `client` when a client wrote them (a value of its `INSERT`, a
/// bound), which holds them to its role, and not a column's own default.
async fn evaluate(
    database: &Arc<Database>,
    state: &mut SessionState,
    expressions: &[(String, &str)],
    client: bool,
) -> io::Result<Result<Vec<Option<String>>, Failure>> {
    let mut out = Vec::with_capacity(expressions.len());
    for chunk in expressions.chunks(VALUES_PER_QUERY) {
        let items: Vec<String> = chunk.iter().map(|(e, cast)| format!("CAST(({e}) AS {cast})")).collect();
        let sql = format!("SELECT {}", items.join(", "));
        // (Its calls were read with the statement it is of.)
        let around = state.body_writers.replace(Vec::new());
        let ran = if client { query_as_caller(database, state, &sql, &[]).await } else { query(database, state, &sql).await };
        state.body_writers = around;
        match ran? {
            Ok(rows) => {
                let mut row = rows.rows.into_iter().next().unwrap_or_default();
                row.resize(chunk.len(), None);
                out.extend(row);
            }
            Err(e) => return Ok(Err(engine(e))),
        }
    }
    Ok(Ok(out))
}

fn printed(kind: Kind, value: &str) -> String {
    match kind {
        Kind::Int => value.to_string(),
        // As PostgreSQL prints a constant of the type.
        Kind::Numeric if value.starts_with(|c: char| c.is_ascii_digit()) && value.contains('.') => value.to_string(),
        _ => crate::auth::quote(value),
    }
}

/// A written bound as its values: the bound, and its catalogue text.
async fn bound_of(
    database: &Arc<Database>,
    state: &mut SessionState,
    loaded: &Loaded,
    name: &str,
    written: &WrittenBound,
) -> io::Result<Result<(Bound, String, String), Failure>> {
    let unreadable = |v: &str| refuse("22P02", format!("the partition bound value {v:?} cannot be read as the key column's type"));
    let width = loaded.kinds.len();
    let (bound_kinds, bound_casts) = (loaded.bound_kinds(), loaded.bound_casts());
    match (written, loaded.parent.strategy) {
        (WrittenBound::Default, _) => Ok(Ok((Bound::Default, "DEFAULT".to_string(), "DEFAULT".to_string()))),
        (WrittenBound::Range { from, to }, Strategy::Range) => {
            for (side, values) in [("FROM", from), ("TO", to)] {
                if values.len() != width {
                    return Ok(Err(refuse("42P16", format!("{side} must specify exactly one value per partitioning column"))));
                }
            }
            let edge_kind = |text: &str| {
                if text.eq_ignore_ascii_case("MINVALUE") {
                    1u8
                } else if text.eq_ignore_ascii_case("MAXVALUE") {
                    2
                } else {
                    0
                }
            };
            // `from`'s values, then `to`'s, each with its column.
            let written: Vec<(usize, &String)> = from.iter().enumerate().chain(to.iter().enumerate()).collect();
            let edges: Vec<u8> = written.iter().map(|(_, text)| edge_kind(text)).collect();
            // After MINVALUE or MAXVALUE a side says nothing more: PostgreSQL
            // asks for the same word to the end.
            for side in edges.chunks(width) {
                if let Some(at) = side.iter().position(|e| *e != 0)
                    && side[at..].iter().any(|e| *e != side[at])
                {
                    let word = if side[at] == 1 { "MINVALUE" } else { "MAXVALUE" };
                    return Ok(Err(refuse("42P16", format!("every bound following {word} must also be {word}"))));
                }
            }
            let expressions: Vec<(String, &str)> = written
                .iter()
                .zip(&edges)
                .filter(|(_, e)| **e == 0)
                .map(|((at, text), _)| (text.to_string(), bound_casts[*at]))
                .collect();
            let mut computed = match evaluate(database, state, &expressions, true).await? {
                Ok(values) => values.into_iter(),
                Err(e) => return Ok(Err(e)),
            };
            let mut values: Vec<Option<String>> = Vec::new();
            let mut ends: Vec<Edge> = Vec::new();
            let mut shown: Vec<String> = Vec::new();
            for ((at, _), edge) in written.iter().zip(&edges) {
                let kind = bound_kinds[*at];
                match edge {
                    1 => {
                        values.push(None);
                        ends.push(Edge::Min);
                        shown.push("MINVALUE".to_string());
                    }
                    2 => {
                        values.push(None);
                        ends.push(Edge::Max);
                        shown.push("MAXVALUE".to_string());
                    }
                    _ => {
                        let Some(value) = computed.next().flatten() else {
                            return Ok(Err(refuse("42601", "cannot specify NULL in range bound")));
                        };
                        if value.contains('\n') {
                            return Ok(Err(refuse("0A000", "a range partition value with a line break is not supported")));
                        }
                        let Some(scalar) = Scalar::parse(kind, &value) else {
                            return Ok(Err(unreadable(&value)));
                        };
                        shown.push(printed(kind, &value));
                        values.push(Some(value));
                        ends.push(Edge::Value(scalar));
                    }
                }
            }
            let to_edges = ends.split_off(width);
            let from_edges = ends;
            if dp::edge_vs_edge(&from_edges, &to_edges) != std::cmp::Ordering::Less {
                return Ok(Err(refuse("42P17", format!("empty range bound specified for partition \"{name}\""))));
            }
            let text = format!("FOR VALUES FROM ({}) TO ({})", shown[..width].join(", "), shown[width..].join(", "));
            let stored = dp::encode_bound(&text, &values, &edges);
            Ok(Ok((Bound::Range { from: from_edges, to: to_edges }, stored, text)))
        }
        (WrittenBound::List(items), Strategy::List) => {
            let is_null = |text: &str| text.trim().eq_ignore_ascii_case("NULL");
            let kind = loaded.kinds[0];
            let expressions: Vec<(String, &str)> = items.iter().filter(|i| !is_null(i)).map(|i| (i.clone(), loaded.casts[0])).collect();
            let computed = match evaluate(database, state, &expressions, true).await? {
                Ok(values) => values,
                Err(e) => return Ok(Err(e)),
            };
            let null = items.iter().any(|i| is_null(i)) || computed.iter().any(Option::is_none);
            let mut scalars = Vec::new();
            let mut values: Vec<Option<String>> = Vec::new();
            let mut shown = Vec::new();
            for value in computed.into_iter().flatten() {
                if value.contains('\n') {
                    return Ok(Err(refuse("0A000", "a list partition value with a line break is not supported")));
                }
                let Some(scalar) = Scalar::parse(kind, &value) else {
                    return Ok(Err(unreadable(&value)));
                };
                if !scalars.contains(&scalar) {
                    scalars.push(scalar);
                    shown.push(printed(kind, &value));
                    values.push(Some(value));
                }
            }
            if null {
                shown.push("NULL".to_string());
                values.push(None);
            }
            let text = format!("FOR VALUES IN ({})", shown.join(", "));
            let edges = vec![0u8; values.len()];
            let stored = dp::encode_bound(&text, &values, &edges);
            Ok(Ok((Bound::List { values: scalars, null }, stored, text)))
        }
        (WrittenBound::Range { .. }, Strategy::List) => {
            Ok(Err(refuse("42P17", "invalid bound specification for a list partition: expected FOR VALUES IN (…)")))
        }
        (WrittenBound::List(_), Strategy::Range) => {
            Ok(Err(refuse("42P17", "invalid bound specification for a range partition: expected FOR VALUES FROM (…) TO (…)")))
        }
    }
}

// ---------------------------------------------------------------------------
// The partition statements
// ---------------------------------------------------------------------------

/// The unique constraint of `schema` that leaves a key column out, if
/// any: each partition keeps its own rows unique, so a constraint is the
/// whole table's only when the whole key is part of it (PostgreSQL's rule).
fn unique_without_key(schema: &TableSchema, keys: &[String]) -> Option<Failure> {
    let has = |columns: &[String]| keys.iter().all(|key| columns.iter().any(|c| c.eq_ignore_ascii_case(key)));
    if let Some(pk) = &schema.primary_key {
        let columns: Vec<String> = pk.split(',').map(|c| c.trim().to_string()).filter(|c| !c.is_empty()).collect();
        if !columns.is_empty() && !has(&columns) {
            return Some(unique_refusal("PRIMARY KEY", keys));
        }
    }
    for k in schema.unique_keys.iter().filter(|k| !k.is_deleted) {
        if k.exclusion.is_some() {
            if let Some(why) = crate::core::database::partitioned::declared_key_refusal(keys, k, &schema.name) {
                return Some(refuse("0A000", why));
            }
        } else if !has(&k.columns) {
            return Some(unique_refusal(&format!("unique constraint \"{}\"", k.name), keys));
        }
    }
    schema
        .fields
        .iter()
        .find(|f| !f.is_deleted && f.is_unique && !has(std::slice::from_ref(&f.name)))
        .map(|f| unique_refusal(&format!("UNIQUE on column \"{}\"", f.name), keys))
}

fn unique_refusal(what: &str, keys: &[String]) -> Failure {
    let columns = keys.iter().map(|k| format!("\"{k}\"")).collect::<Vec<_>>().join(", ");
    let noun = if keys.len() == 1 { "column" } else { "columns" };
    refuse(
        "0A000",
        format!("{what} on a partitioned table must include the partition key {noun} {columns}: each partition keeps its own rows unique"),
    )
}

/// The owner's alone, as `ALTER TABLE` of the parent is.
async fn owner_refusal(database: &Arc<Database>, state: &SessionState, table: &str) -> Option<Failure> {
    if !state.role_rights() {
        return None;
    }
    let probe = format!("ALTER TABLE {} RENAME COLUMN a TO b", quote_ident(table));
    privilege_statements::check(database, state, &probe).await.map(|(code, message)| (code.to_string(), message))
}

/// Has each table of `partitions` number its rows from `parent`'s sequences:
/// every identity column, and the `SERIAL` ones among the columns `serials`
/// that still read the sequence the partition was made with. Each partition
/// counted by itself, and `INSERT INTO parent` gave the same id once per
/// partition.
async fn share_counters(
    database: &Arc<Database>,
    state: &mut SessionState,
    parent: &str,
    partitions: &[String],
    serials: &[String],
) -> io::Result<Result<(), Failure>> {
    use crate::core::rql::column_default::{expression_for, identity_of, IdentityKind};
    use crate::core::rql::sequence;
    let Some(defaults) = database.schema_view(parent).map(|view| view.schema().defaults.clone()) else {
        return Ok(Ok(()));
    };
    for default in defaults.iter().filter(|d| !d.is_deleted) {
        let Some(name) = sequence::parse_nextval(&default.expression) else {
            continue;
        };
        for partition in partitions {
            let Some(view) = database.schema_view(partition) else { continue };
            let theirs = &view.schema().defaults;
            let read = expression_for(&default.column, theirs).and_then(sequence::parse_nextval);
            let numbered = read.as_deref() == Some(name.as_str());
            let own = read.is_some_and(|read| read.eq_ignore_ascii_case(&sequence::sequence_name(partition, &default.column)));
            let kind = identity_of(&default.column, theirs);
            drop(view);
            let change = match default.identity {
                Some(_) if numbered && kind == default.identity => continue,
                Some(identity) => format!(
                    "SET GENERATED {} SEQUENCE NAME {}",
                    if identity == IdentityKind::Always { "ALWAYS" } else { "BY DEFAULT" },
                    quote_ident(&name)
                ),
                None if own && !numbered && serials.iter().any(|c| c.eq_ignore_ascii_case(&default.column)) => {
                    format!("SET DEFAULT {}", default.shown())
                }
                None => continue,
            };
            let sql = format!("ALTER TABLE {} ALTER COLUMN {} {change}", quote_ident(partition), quote_ident(&default.column));
            if let Err(e) = by_the_server(run_plain(database, state, &sql, true)).await? {
                return Ok(Err(e));
            }
        }
    }
    Ok(Ok(()))
}

/// The identity columns of `table` that `parent` numbers.
fn identities_from(database: &Database, table: &str, parent: &TableSchema) -> Vec<String> {
    use crate::core::rql::column_default::expression_for;
    let Some(view) = database.schema_view(table) else {
        return Vec::new();
    };
    view.schema()
        .defaults
        .iter()
        .filter(|d| !d.is_deleted && d.identity.is_some())
        .filter(|d| expression_for(&d.column, &parent.defaults) == Some(d.expression.as_str()))
        .map(|d| d.column.clone())
        .collect()
}

/// Whether a parent's statement is `ALTER TABLE … OWNER TO …`.
fn changes_owner(statement: &str) -> bool {
    matches!(
        crate::core::rql::privileges::parse_privilege_statement(statement),
        Some(Ok(crate::core::rql::privileges::PrivilegeStatement::OwnerTo { .. }))
    )
}

/// `CREATE TABLE … PARTITION BY`, `… PARTITION OF`, `ATTACH` and `DETACH
/// PARTITION`.
pub(super) async fn handle_statement<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    statement: Statement,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    if read_only(state) {
        let verb = match statement {
            Statement::CreateParent { .. } | Statement::CreatePartition { .. } | Statement::HashPartition { .. } => {
                "CREATE TABLE"
            }
            _ => "ALTER TABLE",
        };
        return fail_statement(state, stream, "25006", &read_only_message(verb)).await;
    }
    crate::core::rql::prepared::note_rewritten();
    if let Statement::HashPartition { name, if_not_exists, parent, modulus, remainder } = &statement {
        return match hash_partition(database, state, name, *if_not_exists, parent, *modulus, *remainder).await {
            Ok(()) => send_command_complete(stream, "CREATE TABLE").await,
            Err((code, message)) => fail_statement(state, stream, &code, &message).await,
        };
    }
    let (tag, exists) = match &statement {
        Statement::CreateParent { name, if_not_exists, .. }
        | Statement::CreatePartition { name, if_not_exists, .. }
        | Statement::HashPartition { name, if_not_exists, .. } => {
            ("CREATE TABLE", (*if_not_exists && database.has_table(name)).then(|| name.clone()))
        }
        _ => ("ALTER TABLE", None),
    };
    if let Some(name) = exists {
        crate::core::notice::push("NOTICE", "42P07", format!("relation \"{name}\" already exists, skipping"));
        return send_command_complete(stream, tag).await;
    }
    // Its table is made by a step of its own, past the guards that keep a
    // table from a view's or a sequence's name (`catalog_guards`).
    if let Statement::CreateParent { name, if_not_exists, .. } | Statement::CreatePartition { name, if_not_exists, .. } = &statement
        && state.role_rights()
    {
        match Box::pin(sequence_statements::taken_for_a_table(database, state, name)).await {
            Ok(false) => {}
            Ok(true) if *if_not_exists => {
                crate::core::notice::push("NOTICE", "42P07", format!("relation \"{name}\" already exists, skipping"));
                return send_command_complete(stream, tag).await;
            }
            Ok(true) => return fail_statement(state, stream, "42P07", &format!("relation \"{name}\" already exists")).await,
            Err(e) => return fail_statement(state, stream, "XX000", &e).await,
        }
    }
    let own_block = match begin_own(database, state).await? {
        Ok(own) => own,
        Err((code, message)) => return fail_statement(state, stream, &code, &message).await,
    };
    let result = Box::pin(run_statement_steps(database, state, statement)).await?;
    finish(database, state, stream, own_block, result.map(|()| tag.to_string()), &[]).await
}

async fn run_statement_steps(database: &Arc<Database>, state: &mut SessionState, statement: Statement) -> io::Result<Result<(), Failure>> {
    macro_rules! step {
        ($e:expr) => {
            match $e {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            }
        };
    }
    match statement {
        Statement::CreateParent { name, strategy, keys, table_sql, analytics, .. } => {
            // Asked here: its rows' partitions are made without asking.
            if analytics.is_some()
                && let Err(e) = crate::core::policy_hooks::may_use_feature(&database.name, crate::core::feature_gate::COLUMNAR)
            {
                let (code, message) = crate::core::policy_hooks::refusal_parts(&e);
                return Ok(Err(refuse(code, message)));
            }
            // (The rows of an analytics table go into row groups.)
            let made = run_plain(database, state, &table_sql, true);
            step!(crate::core::rql::json_map::storing_whole(analytics.is_some(), made).await?);
            let Some(view) = database.schema_view(&name) else {
                return Ok(Err(refuse("XX000", format!("the table \"{name}\" was not created"))));
            };
            let schema = view.schema().clone();
            drop(view);
            let fields = visible_fields(&schema);
            let mut named = Vec::with_capacity(keys.len());
            for key in &keys {
                let Some(column) = field(&fields, key) else {
                    return Ok(Err(refuse("42703", format!("column \"{key}\" named in partition key does not exist"))));
                };
                // A row is placed before its generated values are computed.
                if dp::generated_key(database, &name, std::slice::from_ref(key)).is_some() {
                    return Ok(Err(refuse("42P17", format!("cannot use generated column in partition key: \"{key}\" is a generated column"))));
                }
                // The bounds are compared by the values' bytes, which would
                // part values that are equal under the collation.
                if !crate::core::rql::collation::of(&column.name, &schema.fields).is_binary() {
                    return Ok(Err(refuse(
                        "0A000",
                        format!("a partition key over column \"{key}\" is not supported with a case-insensitive collation yet"),
                    )));
                }
                let Some(kind) = Kind::of(column) else {
                    return Ok(Err(refuse(
                        "0A000",
                        format!(
                            "a column of this type cannot be a partition key here: \"{key}\" must be an integer, numeric, \
                             double precision, date, time, timestamp, timestamptz, bytea, text or uuid column"
                        ),
                    )));
                };
                // A `partition_by` column is not compared: its values' buckets are.
                let bucketed = named.is_empty() && keys.len() == 2 && analytics.as_ref().is_some_and(|o| o.partitions.is_some());
                if bucketed && !matches!(kind, Kind::Int | Kind::Text | Kind::Padded | Kind::Uuid) {
                    return Ok(Err(refuse(
                        "42P16",
                        format!("the \"partition_by\" column \"{key}\" of an analytics table must be an integer, text or uuid column"),
                    )));
                }
                if strategy == Strategy::Range && !kind.ordered() && !bucketed {
                    return Ok(Err(refuse(
                        "0A000",
                        format!(
                            "PARTITION BY RANGE needs an integer, numeric, double precision, date, time, timestamp, timestamptz or bytea \
                             column; \"{key}\" is {}",
                            kind.cast()
                        ),
                    )));
                }
                named.push(column.name.clone());
            }
            if let Some(refusal) = unique_without_key(&schema, &named) {
                return Ok(Err(refusal));
            }
            if let Some(options) = &analytics {
                // By time alone, or by `partition_by` and then time.
                if keys.len() != if options.partitions.is_some() { 2 } else { 1 } {
                    return Ok(Err(refuse(
                        "42P16",
                        "an analytics table is partitioned by its time column, after its \"partition_by\" column when \"partitions\" is set",
                    )));
                }
                let time = &keys[keys.len() - 1];
                let kind = field(&fields, time).and_then(Kind::of);
                match (kind, options.time_unit) {
                    (Some(Kind::Date | Kind::Timestamp | Kind::TimestampTz), None) => {}
                    (Some(Kind::Date | Kind::Timestamp | Kind::TimestampTz), Some(_)) => {
                        return Ok(Err(refuse("42P16", format!("\"time_unit\" is for a bigint time column, and \"{time}\" is not one"))));
                    }
                    // (A smaller integer: the end of a partition may be past
                    // its greatest value.)
                    (Some(Kind::Int), Some(_)) if field(&fields, time).is_some_and(|c| c.db_type == crate::core::db_type::DbType::I64) => {}
                    (Some(Kind::Int), None) => {
                        return Ok(Err(refuse(
                            "42P16",
                            format!(
                                "the time column \"{time}\" of an analytics table must be a timestamptz, timestamp or date, or a bigint \
                                 with \"time_unit\" set to what it counts: seconds, milliseconds or microseconds"
                            ),
                        )));
                    }
                    _ => {
                        return Ok(Err(refuse(
                            "42P16",
                            format!("the time column \"{time}\" of an analytics table must be a timestamptz, timestamp, date or bigint"),
                        )));
                    }
                }
                if let Some(e) = column_only_refusal(options, &schema, &name) {
                    return Ok(Err(e));
                }
                // Refused now, not at the first row.
                step!(
                    crate::core::rql::analytics::place(options, kind.unwrap_or(Kind::Date), &[], 0)
                        .map_err(|(code, message)| refuse(code, message))
                );
            }
            step!(
                dp::store_parent(database, &name, strategy, &named, &[table_sql], analytics.as_ref(), state.current_tx())
                    .await
                    .map_err(engine)
            );
            Ok(Ok(()))
        }
        Statement::CreatePartition { name, parent, bound, method, .. } => {
            if let Some(Err(e)) = method.as_deref().map(crate::core::rql::lexer_ct::access_method_named) {
                let (code, message) = e.split_once(": ").unwrap_or(("42704", e.as_str()));
                return Ok(Err(refuse(code, message)));
            }
            // (A partition made beside a statement: that one holds it.)
            if !state.parent_held {
                step!(lock_parent(database, &parent, TableMode::RowExclusive).await);
            }
            let Some(loaded) = step!(load_now(database, state, &parent).await) else {
                return Ok(Err(not_partitioned(database, &parent)));
            };
            if let Some(e) = owner_refusal(database, state, &loaded.parent.name).await {
                return Ok(Err(e));
            }
            if database.has_table(&name) {
                return Ok(Err(refuse("42P07", format!("relation \"{name}\" already exists"))));
            }
            let (bound, stored, text) = step!(bound_of(database, state, &loaded, &name, &bound).await?);
            step!(admit(database, state, &loaded, &name, &bound, &text).await?);
            for statement in &loaded.parent.recipe {
                // Not the parent's owner: a new partition is its creator's,
                // as in PostgreSQL. Replayed, `ALTER TABLE parent OWNER TO r`
                // was refused for r itself ("must be owner of table
                // <partition>": the partition had no owner yet), so no role
                // a parent was handed to could add a partition to it.
                if changes_owner(statement) {
                    continue;
                }
                let own = dp::retarget(&dp::without_identity_options(statement), &loaded.parent.name, &name);
                // A JSON column is kept as the parent keeps it.
                let whole = !loaded.schema.json_columns.iter().any(|c| !c.is_deleted);
                let made = by_the_server(run_recipe(database, state, &own));
                step!(crate::core::rql::json_map::storing_whole(whole, made).await?);
            }
            // The parent's sequences number every partition's rows: a
            // partition made from the recipe has sequences of its own.
            let serials: Vec<String> = loaded.schema.defaults.iter().map(|d| d.column.clone()).collect();
            step!(share_counters(database, state, &loaded.parent.name, std::slice::from_ref(&name), &serials).await?);
            // And a partition made before 1.3.0, when each identity column
            // counted alone.
            step!(share_counters(database, state, &loaded.parent.name, &loaded.partition_names(), &[]).await?);
            // Column-only from the start: empty, it changes kind at no cost,
            // and every row it is given is written into row groups.
            // Last: such a table takes no `SET DEFAULT`.
            #[cfg(feature = "columnar")]
            if method.is_none() && loaded.parent.analytics.as_ref().is_some_and(|o| o.column_only_at_once()) {
                let sql = format!("ALTER TABLE {} SET ACCESS METHOD column_only", quote_ident(&name));
                step!(run_plain(database, state, &sql, true).await?);
            }
            if let Some(method) = &method {
                let sql = format!("ALTER TABLE {} SET ACCESS METHOD {}", quote_ident(&name), quote_ident(method));
                step!(run_plain(database, state, &sql, true).await?);
            }
            step!(dp::store_partition(database, &loaded.parent, &name, &stored, state.current_tx()).await.map_err(engine));
            Ok(Ok(()))
        }
        Statement::Attach { parent, name, bound } => {
            step!(lock_parent(database, &parent, TableMode::RowExclusive).await);
            let Some(loaded) = step!(load_now(database, state, &parent).await) else {
                return Ok(Err(not_partitioned(database, &parent)));
            };
            if let Some(e) = owner_refusal(database, state, &loaded.parent.name).await {
                return Ok(Err(e));
            }
            let temporary = |n: &str| n.starts_with(crate::core::rql::cte::TEMP_TABLE_PREFIX);
            if temporary(&name) && !temporary(&loaded.parent.name) {
                return Ok(Err(refuse(
                    "42P16",
                    format!("cannot attach a temporary relation as partition of permanent relation \"{}\"", loaded.parent.name),
                )));
            }
            if let Some(e) = owner_refusal(database, state, &name).await {
                return Ok(Err(e));
            }
            if crate::core::rql::triggers::may_have_triggers(database, &name).await {
                let all = step!(crate::core::rql::triggers::load(database, Some(&name), state.current_tx()).await.map_err(engine));
                if let Some(trigger) = all.iter().find(|t| t.row_level && t.has_tables()) {
                    return Ok(Err(refuse(
                        "0A000",
                        format!(
                            "trigger \"{}\" prevents table \"{name}\" from becoming a partition \
                             (DETAIL: ROW triggers with transition tables are not supported on partitions.)",
                            trigger.name
                        ),
                    )));
                }
            }
            // No row goes in between the count of its rows and the bound.
            if database.has_table(&name) {
                step!(lock_parent(database, &name, TableMode::AccessExclusive).await);
            }
            let Some(view) = database.schema_view(&name) else {
                return Ok(Err(refuse("42P01", format!("relation \"{name}\" does not exist"))));
            };
            let refusal = (loaded.parent.analytics.as_ref())
                .and_then(|o| column_only_refusal(o, view.schema(), &name))
                .or_else(|| attached::refusal(&loaded, view.schema(), &name));
            drop(view);
            if let Some(e) = refusal {
                return Ok(Err(e));
            }
            let tx = state.current_tx();
            if step!(dp::parent_of(database, &name, tx).await.map_err(engine)).is_some() {
                return Ok(Err(refuse("42809", format!("\"{name}\" is already a partition"))));
            }
            let own: Vec<(String, String)> = crate::core::rql::catalog_model::table_parts(database, &name)
                .map(|(_, _, own)| own.into_iter().filter(|c| c.contype == "c").map(|c| (c.name, c.definition)).collect())
                .unwrap_or_default();
            let lacking = crate::core::rql::unenforced::not_attachable(database, &loaded.parent.name, &name, &own, tx);
            if let Some(e) = Box::pin(lacking).await {
                return Ok(Err(refuse(e.0, e.1)));
            }
            if step!(load(database, state, &name).await).is_some() {
                return Ok(Err(refuse("0A000", "attaching a partitioned table as a partition (sub-partitioning) is not supported")));
            }
            let (bound, stored, text) = step!(bound_of(database, state, &loaded, &name, &bound).await?);
            step!(admit(database, state, &loaded, &name, &bound, &text).await?);
            // Every row it holds must be one the bound takes.
            let partition = Partition { name: name.clone(), bound, written: text };
            let condition = loaded.condition(&partition);
            let table = quote_ident(&name);
            let fits = if loaded.parent.buckets().is_some() {
                // A row's bucket is computed from its key: no statistics tell
                // it, so the rows are read, and once.
                let strays = format!("SELECT count(*) FROM {table} WHERE NOT COALESCE({condition}, FALSE)");
                step!(count(database, state, &strays).await?) == "0"
            } else {
                let all = step!(count(database, state, &format!("SELECT count(*) FROM {table}")).await?);
                all == "0" || all == step!(count(database, state, &format!("SELECT count(*) FROM {table} WHERE {condition}")).await?)
            };
            if !fits {
                return Ok(Err(refuse("23514", format!("partition constraint of relation \"{name}\" is violated by some row"))));
            }
            // Its identity columns are the parent's from now on, as in
            // PostgreSQL; a SERIAL's own default stays.
            step!(share_counters(database, state, &loaded.parent.name, std::slice::from_ref(&name), &[]).await?);
            // The parent's keys: each partition holds its own rows to them.
            for statement in attached::keys_to_add(database, &loaded, &name) {
                step!(by_the_server(run_plain(database, state, &statement, true)).await?);
            }
            // And its other indexes.
            for statement in step!(attached::indexes_to_add(database, state, &loaded, &name).await?) {
                step!(by_the_server(run_plain(database, state, &statement, true)).await?);
            }
            step!(dp::store_partition(database, &loaded.parent, &name, &stored, tx).await.map_err(engine));
            // The parent's foreign keys, which its rows are held to from now
            // on: last, for one may reference another of its own rows.
            for statement in foreign_keys_to_add(database, &loaded, &name) {
                step!(by_the_server(run_plain(database, state, &statement, true)).await?);
            }
            // The files it took are in the parent now.
            #[cfg(feature = "columnar")]
            step!(crdb::after_attach(database, tx, &name, &loaded.parent.name).await.map_err(engine));
            Ok(Ok(()))
        }
        // Answered before a block is opened (`handle_statement`).
        Statement::HashPartition { .. } => Ok(Ok(())),
        Statement::Detach { parent, name } => {
            step!(lock_parent(database, &parent, TableMode::RowExclusive).await);
            let Some(loaded) = step!(load_now(database, state, &parent).await) else {
                return Ok(Err(not_partitioned(database, &parent)));
            };
            if let Some(e) = owner_refusal(database, state, &loaded.parent.name).await {
                return Ok(Err(e));
            }
            if !loaded.parent.partitions.iter().any(|p| p.name.eq_ignore_ascii_case(&name)) {
                return Ok(Err(refuse(
                    "42P01",
                    format!("relation \"{name}\" is not a partition of relation \"{}\"", loaded.parent.name),
                )));
            }
            step!(leaves_no_reference(database, state, &loaded.parent.name, &name).await?);
            // A column numbered by the parent is no identity of a table that
            // is no longer part of it (PostgreSQL's rule).
            for column in identities_from(database, &name, &loaded.schema) {
                let sql = format!("ALTER TABLE {} ALTER COLUMN {} DROP IDENTITY", quote_ident(&name), quote_ident(&column));
                step!(by_the_server(run_plain(database, state, &sql, true)).await?);
            }
            // What it had of the parent that no row is held to is its own.
            let tx = state.current_tx();
            for kept in Box::pin(crate::core::rql::unenforced::of_table(database, &name, tx)).await.into_iter().filter(|k| k.inherited) {
                let target = crate::core::rql::comments::Target::Unenforced { table: name.clone(), name: kept.name };
                step!(crate::core::rql::comments::note(database, target, Some(&kept.definition), tx).await.map_err(engine));
            }
            step!(dp::detach(database, &name, tx).await.map_err(engine));
            Ok(Ok(()))
        }
    }
}

/// The statements that give the table `name`, attached to the parent, the
/// foreign keys of it that it does not have.
fn foreign_keys_to_add(database: &Database, loaded: &Loaded, name: &str) -> Vec<String> {
    use crate::core::rql::collation::base_of_key;
    let wanted = &loaded.schema.foreign_keys;
    if wanted.is_empty() {
        return Vec::new();
    }
    let Some(view) = database.schema_view(name) else { return Vec::new() };
    let has = &view.schema().foreign_keys;
    let list = |columns: &[String]| columns.iter().map(|c| quote_ident(&base_of_key(c))).collect::<Vec<_>>().join(", ");
    let mut out = Vec::new();
    for fk in wanted.iter().filter(|fk| !fk.is_deleted) {
        if has.iter().any(|k| !k.is_deleted && k.parent_table.eq_ignore_ascii_case(&fk.parent_table) && dp::same_columns(k, fk)) {
            continue;
        }
        let set = match fk.on_delete_columns.as_slice() {
            [] => String::new(),
            columns => format!(" ({})", list(columns)),
        };
        out.push(format!(
            "ALTER TABLE {} ADD CONSTRAINT {} FOREIGN KEY ({}) REFERENCES {} ({}){} ON DELETE {}{set} ON UPDATE {}{}",
            quote_ident(name),
            quote_ident(&dp::own_name(&fk.name, &loaded.parent.name, name)),
            list(&fk.columns),
            quote_ident(&fk.parent_table),
            list(&fk.parent_columns),
            if fk.match_full { " MATCH FULL" } else { "" },
            fk.on_delete.sql(),
            fk.on_update.sql(),
            fk.deferral.sql(),
        ));
    }
    out
}

/// Whether the partition `name` may be taken out of `parent`: not while a row
/// references one of its rows as the parent's (23503, as in PostgreSQL, also
/// for a row of its own).
async fn leaves_no_reference(
    database: &Arc<Database>,
    state: &mut SessionState,
    parent: &str,
    name: &str,
) -> io::Result<Result<(), Failure>> {
    use crate::core::rql::collation::base_of_key;
    let keys = database.referencing_keys(parent);
    if keys.is_empty() {
        return Ok(Ok(()));
    }
    // A row that is being written found its parent here, and holds the table.
    if let Err(e) = lock_parent(database, name, TableMode::AccessExclusive).await {
        return Ok(Err(e));
    }
    for (child, fk) in keys {
        if fk.is_deleted || child.eq_ignore_ascii_case(parent) {
            continue;
        }
        let same: Vec<String> =
            fk.columns.iter().zip(&fk.parent_columns).map(|(c, p)| format!("rdb_child.{} = rdb_gone.{}", quote_ident(c), quote_ident(p))).collect();
        let shown: Vec<String> = fk.columns.iter().map(|c| format!("(rdb_child.{})::text", quote_ident(&base_of_key(c)))).collect();
        let sql = format!(
            "SELECT '(' || {} || ')' FROM {} AS rdb_child JOIN {} AS rdb_gone ON {} LIMIT 1",
            shown.join(" || ', ' || "),
            quote_ident(&child),
            quote_ident(name),
            same.join(" AND ")
        );
        let found = crate::core::rql::statement_snapshot::under(as_of_now(database, state), Box::pin(count(database, state, &sql))).await?;
        match found {
            Ok(key) if key.is_empty() => {}
            Ok(key) => {
                let of = if dp::onto_itself(database, &child, &fk) { parent } else { child.as_str() };
                return Ok(Err(refuse(
                    "23503",
                    format!(
                        "removing partition \"{name}\" violates foreign key constraint \"{}\": key ({})={key} is still referenced from table \"{of}\"",
                        fk.name,
                        fk.column_list()
                    ),
                )));
            }
            Err(e) => return Ok(Err(e)),
        }
    }
    Ok(Ok(()))
}

/// `CREATE TABLE name PARTITION OF parent FOR VALUES WITH (MODULUS m,
/// REMAINDER r)` ([`Statement::HashPartition`]): nothing to create, so a
/// check and a notice. The parent must be a table the engine partitions by
/// hash (a RANGE or LIST parent takes no hash bound, as in PostgreSQL), the
/// session its owner, and the name free. Writes nothing, so no block of its
/// own; a `DO` loop of 1,024 of them costs 1,024 lookups.
async fn hash_partition(
    database: &Arc<Database>,
    state: &SessionState,
    name: &str,
    if_not_exists: bool,
    parent: &str,
    modulus: u32,
    remainder: u32,
) -> Result<(), Failure> {
    if database.partitioned_table(parent).is_none() {
        if load(database, state, parent).await?.is_some() {
            return Err(refuse(
                "42P16",
                format!("invalid bound specification for a range or list partition: \"{parent}\" is not partitioned by hash"),
            ));
        }
        return Err(if database.has_table(parent) {
            refuse("42809", format!("\"{parent}\" is not partitioned"))
        } else {
            refuse("42P01", format!("relation \"{parent}\" does not exist"))
        });
    }
    if let Some(e) = owner_refusal(database, state, parent).await {
        return Err(e);
    }
    if database.has_table(name) {
        if if_not_exists {
            crate::core::notice::push("NOTICE", "42P07", format!("relation \"{name}\" already exists, skipping"));
            return Ok(());
        }
        return Err(refuse("42P07", format!("relation \"{name}\" already exists")));
    }
    crate::core::notice::push(
        "NOTICE",
        "00000",
        format!(
            "partition \"{name}\" (modulus {modulus}, remainder {remainder}) is not created: RasterizedDB places the \
             rows of \"{parent}\", partitioned by hash, across partitions of its own; insert into, query and index \
             \"{parent}\""
        ),
    );
    Ok(())
}

/// A hash `PARTITION OF` in a PL/pgSQL body (`EXECUTE` in a `DO` block):
/// `Some` with its answer when `parsed` is one, refused as at the top level
/// when the statement could not be read; `None` for any other partitioning
/// statement, which goes on as before.
pub(super) async fn hash_partition_in_body(
    database: &Arc<Database>,
    state: &SessionState,
    parsed: Result<Statement, crate::core::rql::declared_partitions::Refusal>,
) -> Option<Result<(), Failure>> {
    match parsed {
        Ok(Statement::HashPartition { name, if_not_exists, parent, modulus, remainder }) => {
            if read_only(state) {
                return Some(Err(refuse("25006", read_only_message("CREATE TABLE"))));
            }
            Some(hash_partition(database, state, &name, if_not_exists, &parent, modulus, remainder).await)
        }
        Err((code, message)) if message.contains("hash partition") => Some(Err(refuse(code, message))),
        _ => None,
    }
}

fn not_partitioned(database: &Database, name: &str) -> Failure {
    // A hash-partitioned table's partitions are the engine's own: there is
    // nothing to name, attach or detach, which is a feature refusal, not a
    // table that is not partitioned.
    if database.partitioned_table(name).is_some() {
        return refuse(
            "0A000",
            format!(
                "PARTITION OF, ATTACH PARTITION and DETACH PARTITION are not supported on \"{name}\": it is \
                 partitioned by HASH, whose partitions RasterizedDB creates and places itself, with no names; set \
                 their number with PARTITIONS n on its CREATE TABLE. Named partitions are RANGE and LIST partitioning's"
            ),
        );
    }
    if database.has_table(name) {
        refuse("42809", format!("\"{name}\" is not partitioned"))
    } else {
        refuse("42P01", format!("relation \"{name}\" does not exist"))
    }
}

async fn count(database: &Arc<Database>, state: &mut SessionState, sql: &str) -> io::Result<Result<String, Failure>> {
    Ok(match query(database, state, sql).await? {
        Ok(rows) => Ok(rows.rows.first().and_then(|r| r.first()).cloned().flatten().unwrap_or_default()),
        Err(e) => Err(engine(e)),
    })
}

/// Whether the parent can take a new partition `name` with `bound`: no
/// overlap, room for it, and no row of the default partition that the new
/// one would take.
async fn admit(
    database: &Arc<Database>,
    state: &mut SessionState,
    loaded: &Loaded,
    name: &str,
    bound: &Bound,
    text: &str,
) -> io::Result<Result<(), Failure>> {
    let parent = &loaded.parent;
    if parent.partitions.len() >= dp::MAX_PARTITIONS {
        return Ok(Err(refuse(
            "54000",
            format!("\"{}\" has {} partitions, the most a table may have", parent.name, dp::MAX_PARTITIONS),
        )));
    }
    if let Some(other) = parent.overlapping(bound) {
        let message = if *bound == Bound::Default {
            format!("partition \"{name}\" conflicts with existing default partition \"{}\"", other.name)
        } else {
            format!("partition \"{name}\" would overlap partition \"{}\"", other.name)
        };
        return Ok(Err(refuse("42P17", message)));
    }
    if *bound == Bound::Default {
        return Ok(Ok(()));
    }
    if let Some(default) = parent.partitions.iter().find(|p| p.bound == Bound::Default) {
        let new = Partition { name: name.to_string(), bound: bound.clone(), written: text.to_string() };
        // It takes fewer rows from now on: none goes in that is counted
        // neither here nor by whoever writes it.
        if let Err(e) = lock_parent(database, &default.name, TableMode::AccessExclusive).await {
            return Ok(Err(e));
        }
        let condition = loaded.condition(&new);
        let sql = format!("SELECT count(*) FROM {} WHERE {condition}", quote_ident(&default.name));
        match count(database, state, &sql).await? {
            Ok(n) if n == "0" => {}
            Ok(_) => {
                return Ok(Err(refuse(
                    "23514",
                    format!("updated partition constraint for default partition \"{}\" would be violated by some row", default.name),
                )));
            }
            Err(e) => return Ok(Err(e)),
        }
    }
    Ok(Ok(()))
}

// ---------------------------------------------------------------------------
// Statements on a parent that are not reads or writes of its rows
// ---------------------------------------------------------------------------

/// The table a trigger or policy statement is on.
fn object_table(stmt: &str) -> Option<(&'static str, String)> {
    let head = stmt.trim_start().as_bytes();
    if !(head.len() > 6 && (head[..6].eq_ignore_ascii_case(b"CREATE") || head[..5].eq_ignore_ascii_case(b"ALTER"))) {
        return None;
    }
    let (toks, _) = lock_set::tokens_spanned(stmt);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    let what = if !kw(0, "CREATE") && !kw(0, "ALTER") {
        return None;
    } else if toks.iter().take(4).any(|t| lock_set::is_kw(t, "TRIGGER")) {
        "a trigger"
    } else {
        return None;
    };
    let on = (1..toks.len()).find(|&i| kw(i, "ON") && lock_set::depth_at(&toks, i) == 0)?;
    let (name, _, _) = lock_set::relation_span_at(&toks, on + 1)?;
    Some((what, name))
}

/// Whether `ALTER TABLE` `stmt` would drop, rename or retype `key`.
fn alters_key(stmt: &str, key: &str) -> bool {
    let (toks, _) = lock_set::tokens_spanned(stmt);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    let is_key = |i: usize| match toks.get(i) {
        Some(Tok::Word { text, quoted }) => lock_set::word_text(text, *quoted).eq_ignore_ascii_case(key),
        _ => false,
    };
    (0..toks.len()).any(|i| {
        let mut at = i + 1;
        if kw(at, "COLUMN") {
            at += 1;
        }
        if kw(i, "DROP") {
            if kw(at, "IF") && kw(at + 1, "EXISTS") {
                at += 2;
            }
            // `DROP CONSTRAINT k` and `DROP NOT NULL` name no column here.
            return is_key(at);
        }
        if kw(i, "RENAME") {
            return is_key(at) && kw(at + 1, "TO");
        }
        if kw(i, "ALTER") && i > 0 {
            return is_key(at) && (kw(at + 1, "TYPE") || (kw(at + 1, "SET") && kw(at + 2, "DATA")));
        }
        false
    })
}

/// The columns a `CREATE [UNIQUE] INDEX` is on: the words of its first
/// parenthesised list.
fn index_names_column(stmt: &str, key: &str) -> bool {
    let (toks, _) = lock_set::tokens_spanned(stmt);
    let Some(open) = toks.iter().position(|t| *t == Tok::Punct('(')) else {
        return false;
    };
    let close = lock_set::past_parens(&toks, open);
    toks[open..close.min(toks.len())].iter().any(|t| match t {
        Tok::Word { text, quoted } => lock_set::word_text(text, *quoted).eq_ignore_ascii_case(key),
        _ => false,
    })
}

/// What is asked of a parent other than its rows: DDL carried to its
/// partitions, and what a parent does not take (a trigger, a policy, a
/// `COPY … FROM`). `Ok(true)` when the statement was answered here.
pub(super) fn intercept<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    stmt: &str,
) -> super::OnTheHeap<impl std::future::Future<Output = io::Result<bool>>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    Box::pin(ask_parent(database, state, stream, stmt))
}

/// [`intercept`]'s work.
async fn ask_parent<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    stmt: &str,
) -> io::Result<bool>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    if let Some((what, table)) = object_table(stmt) {
        return match load(database, state, &table).await {
            Ok(Some(_)) => {
                let message = format!(
                    "{what} on the partitioned table \"{table}\" is not supported: statements on it are run on its \
                     partitions, so set it on each partition"
                );
                fail_statement(state, stream, "0A000", &message).await?;
                Ok(true)
            }
            Ok(None) => Ok(false),
            Err((code, message)) => {
                fail_statement(state, stream, &code, &message).await?;
                Ok(true)
            }
        };
    }
    if analytics::manage(database, state, stream, stmt).await?.is_some() {
        return Ok(true);
    }
    let Some(ddl) = dp::parent_ddl(stmt) else {
        return Ok(false);
    };
    let table = match &ddl {
        ParentDdl::Alter { table } | ParentDdl::Rename { table, .. } | ParentDdl::CreateIndex { table } | ParentDdl::Truncate { table, .. } => {
            table.clone()
        }
    };
    let loaded = match load(database, state, &table).await {
        Ok(Some(loaded)) => loaded,
        Ok(None) => return Ok(false),
        Err((code, message)) => {
            fail_statement(state, stream, &code, &message).await?;
            return Ok(true);
        }
    };
    // The rename is the engine's; the catalogue follows it afterwards
    // (`after_table_ddl`).
    if matches!(ddl, ParentDdl::Rename { .. }) {
        return Ok(false);
    }
    crate::core::rql::prepared::note_rewritten();
    let verb = match &ddl {
        ParentDdl::Alter { .. } | ParentDdl::Rename { .. } => "ALTER TABLE",
        ParentDdl::CreateIndex { .. } => "CREATE INDEX",
        ParentDdl::Truncate { .. } => "TRUNCATE TABLE",
    };
    let refusal = match read_only(state) {
        true => Some(refuse("25006", read_only_message(verb))),
        false => key_refusal(stmt, &ddl, &loaded.parent.keys),
    };
    let refusal = match refusal {
        Some(r) => Some(r),
        // Before the catalogue guards, which hold the owner's check.
        None if state.role_rights() => {
            let refusal = match privilege_statements::check(database, state, stmt).await {
                None => match Box::pin(super::policy_paths::called_refusal(database, state, stmt)).await {
                    None => Box::pin(sequence_statements::declared_refusal(database, state.current_tx(), stmt)).await,
                    refusal => refusal,
                },
                refusal => refusal,
            };
            refusal.map(|(code, message)| (code.to_string(), message))
        }
        None => None,
    };
    // Its rows are its partitions', which `ONLY` leaves out.
    let refusal = refusal.or_else(|| {
        matches!(ddl, ParentDdl::Truncate { only: true, .. }).then(|| refuse("42809", "cannot truncate only a partitioned table"))
    });
    // And a column dropped is dropped of all of them.
    let refusal = refusal.or_else(|| {
        (matches!(ddl, ParentDdl::Alter { .. })
            && !state.partition_internal
            && !loaded.parent.partitions.is_empty()
            && crate::core::rql::ddl_words::dropped_of_only(stmt)
                .iter()
                .any(|dropped| loaded.fields.iter().any(|field| field.name.eq_ignore_ascii_case(dropped))))
        .then(|| refuse("42P16", "cannot drop column from only the partitioned table when partitions exist"))
    });
    if let Some((code, message)) = refusal {
        fail_statement(state, stream, &code, &message).await?;
        return Ok(true);
    }
    let own_block = match begin_own(database, state).await? {
        Ok(own) => own,
        Err((code, message)) => {
            fail_statement(state, stream, &code, &message).await?;
            return Ok(true);
        }
    };
    // What it says of the parent is said with its own completion: each
    // statement it runs, the block's end too, took the notices with it.
    let notices = crate::core::notice::hold();
    // Only now, for a role that may change the table: one that may not would
    // hold up its readers by asking.
    let result = match Box::pin(lock_with_partitions(database, state, &table)).await {
        Ok(loaded) => Box::pin(change_parent(database, state, stmt, &ddl, &table, &loaded)).await?,
        Err(failure) => Err(failure),
    };
    drop(notices);
    finish(database, state, stream, own_block, result, &[]).await?;
    Ok(true)
}

/// Whether `stmt` is a `CREATE` or `DROP INDEX CONCURRENTLY`, which PostgreSQL
/// has not for a partitioned table's index.
fn says_concurrently(stmt: &str) -> bool {
    super::trigger_exec::index_concurrently(crate::core::sql_scan::after_leading_comments(stmt)).is_some()
}

/// Why a parent with the key columns `keys` does not take `ddl`.
fn key_refusal(stmt: &str, ddl: &ParentDdl, keys: &[String]) -> Option<Failure> {
    match ddl {
        ParentDdl::Alter { .. } => keys
            .iter()
            .find(|key| alters_key(stmt, key))
            .map(|key| refuse("0A000", format!("the partition key column \"{key}\" cannot be dropped, renamed or retyped"))),
        ParentDdl::CreateIndex { table } if says_concurrently(stmt) => Some(refuse(
            "0A000",
            format!("cannot create index on partitioned table \"{}\" concurrently", crate::core::sql_scan::shown_spaces(table)),
        )),
        ParentDdl::CreateIndex { .. }
            if lock_set::tokens_spanned(stmt).0.get(1).is_some_and(|t| lock_set::is_kw(t, "UNIQUE"))
                && !keys.iter().all(|key| index_names_column(stmt, key)) =>
        {
            Some(unique_refusal("a unique index", keys))
        }
        _ => None,
    }
}

/// [`carry_ddl`] for `loaded`, the parent `table` as it is under its locks,
/// with the views that name a column it changes.
async fn change_parent(
    database: &Arc<Database>,
    state: &mut SessionState,
    stmt: &str,
    ddl: &ParentDdl,
    table: &str,
    loaded: &Loaded,
) -> io::Result<Result<String, Failure>> {
    use super::view_statements::{ColumnChange, after_columns_change, before_columns_change, column_change};
    // (Another table of the name may have come while it waited.)
    if let Some(failure) = key_refusal(stmt, ddl, &loaded.parent.keys) {
        return Ok(Err(failure));
    }
    // The views that name a column it changes follow it, or refuse it.
    let mut views = ColumnChange::Unseen;
    if matches!(ddl, ParentDdl::Alter { .. }) {
        // (As the partitions are: a view made since a block's snapshot too.)
        let tables = [table];
        let change = column_change(database, stmt, &tables, None, state.current_tx());
        views = crate::core::rql::statement_snapshot::under(as_of_now(database, state), change).await;
    }
    if let ColumnChange::Refused(code, message) = &views {
        return Ok(Err((code.to_string(), message.clone())));
    }
    if let Err(failure) = before_columns_change(database, state, &views).await? {
        return Ok(Err(failure));
    }
    let tag = match carry_ddl(database, state, stmt, ddl, loaded).await? {
        Ok(tag) => tag,
        Err(failure) => return Ok(Err(failure)),
    };
    Ok(after_columns_change(database, state.current_tx(), &views).await.map(|()| tag))
}

/// `DROP INDEX` of an index made on a parent: each partition's copy goes
/// first (`IF EXISTS`: a partition may have dropped its own), then the
/// parent's, and the `CREATE INDEX` leaves the recipe, so a partition made
/// later does not have it. `Ok(false)` when it names no parent's index.
pub(super) async fn drop_parent_index<S>(database: &Arc<Database>, state: &mut SessionState, stream: &mut S, stmt: &str) -> io::Result<bool>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let Some(names) = dp::dropped_indexes(stmt) else {
        return Ok(false);
    };
    let parents = match dp::parent_names(database, state.current_tx()).await {
        Ok(parents) => parents,
        Err(_) => return Ok(false),
    };
    // Each parent that made one of the named indexes, with those it made.
    let mut found: Vec<(Vec<String>, Loaded)> = Vec::new();
    for parent in parents {
        let loaded = match load(database, state, &parent).await {
            Ok(Some(loaded)) => loaded,
            Ok(None) => continue,
            Err((code, message)) => {
                fail_statement(state, stream, &code, &message).await?;
                return Ok(true);
            }
        };
        let made = made_indexes(&loaded, &names);
        if !made.is_empty() {
            found.push((made, loaded));
        }
    }
    if found.is_empty() {
        return Ok(false);
    }
    crate::core::rql::prepared::note_rewritten();
    if read_only(state) {
        fail_statement(state, stream, "25006", &read_only_message("this statement")).await?;
        return Ok(true);
    }
    if state.role_rights()
        && let Some((code, message)) = privilege_statements::check(database, state, stmt).await
    {
        fail_statement(state, stream, code, &message).await?;
        return Ok(true);
    }
    if says_concurrently(stmt)
        && let Some(index) = found.iter().find_map(|(made, _)| made.first())
    {
        let message = format!("cannot drop partitioned index \"{}\" concurrently", crate::core::sql_scan::shown_spaces(index));
        fail_statement(state, stream, "0A000", &message).await?;
        return Ok(true);
    }
    let own_block = match begin_own(database, state).await? {
        Ok(own) => own,
        Err((code, message)) => {
            fail_statement(state, stream, &code, &message).await?;
            return Ok(true);
        }
    };
    // As an `ALTER TABLE` of each parent: a partition made meanwhile would
    // have kept its index.
    found.sort_by(|(_, a), (_, b)| a.parent.name.cmp(&b.parent.name));
    let mut failed = None;
    for (made, loaded) in &mut found {
        match Box::pin(lock_with_partitions(database, state, &loaded.parent.name)).await {
            Ok(now) => {
                *made = made_indexes(&now, &names);
                *loaded = now;
            }
            Err(failure) => {
                failed = Some(failure);
                break;
            }
        }
    }
    let result = match failed {
        Some(failure) => Err(failure),
        None => Box::pin(drop_parent_index_steps(database, state, stmt, &found)).await?,
    };
    finish(database, state, stream, own_block, result, &[]).await?;
    Ok(true)
}

/// Those of `names`, lowercased, that a `CREATE INDEX` on the parent made.
fn made_indexes(loaded: &Loaded, names: &[String]) -> Vec<String> {
    names
        .iter()
        .filter(|name| loaded.parent.recipe.iter().any(|step| dp::created_index(step).as_deref() == Some(name.as_str())))
        .cloned()
        .collect()
}

async fn drop_parent_index_steps(
    database: &Arc<Database>,
    state: &mut SessionState,
    stmt: &str,
    found: &[(Vec<String>, Loaded)],
) -> io::Result<Result<String, Failure>> {
    let there = super::index_statements::stored_names(database, state).await;
    for (indexes, loaded) in found {
        for index in indexes {
            // The partition's is named after the parent's as it was written.
            let Some(step) = loaded.parent.recipe.iter().find(|step| dp::created_index(step).as_deref() == Some(index.as_str())) else {
                continue;
            };
            for partition in &loaded.parent.partitions {
                // (The second is what an older version called it where the
                // parent's name has capitals.)
                let theirs = [
                    dp::created_index_as_written(&dp::retarget(step, &loaded.parent.name, &partition.name)),
                    dp::created_index_as_written(step).map(|name| format!("{}_{name}", partition.name)),
                ];
                let is = |stored: &str| theirs.iter().flatten().any(|name| name == stored);
                let is_nearly = |stored: &str| theirs.iter().flatten().any(|name| name.eq_ignore_ascii_case(stored));
                // One that a partition has dropped is passed over in silence.
                let stored = there.iter().find(|name| is(name.as_str())).or_else(|| there.iter().find(|name| is_nearly(name.as_str())));
                let Some(stored) = stored else { continue };
                if let Err(e) = run_plain(database, state, &format!("DROP INDEX IF EXISTS {}", quote_ident(stored)), true).await? {
                    return Ok(Err(e));
                }
            }
        }
    }
    let tag = match run_plain(database, state, stmt.trim().trim_end_matches(';'), true).await? {
        Ok(tag) => tag,
        Err(e) => return Ok(Err(e)),
    };
    for (indexes, loaded) in found {
        let recipe: Vec<String> = loaded
            .parent
            .recipe
            .iter()
            .filter(|step| dp::created_index(step).is_none_or(|made| !indexes.contains(&made)))
            .cloned()
            .collect();
        if let Err(e) = dp::store_recipe(database, &loaded.parent.name, &recipe, state.current_tx()).await {
            return Ok(Err(engine(e)));
        }
    }
    Ok(Ok(if tag.is_empty() { "DROP INDEX".to_string() } else { tag }))
}

/// A key of a table that covers every row.
struct TableKey {
    name: String,
    columns: Vec<String>,
    primary: bool,
    /// `NULLS NOT DISTINCT`, which another key over the same columns is not.
    nulls_equal: bool,
    /// What an exclusion constraint compares (`exclusion::rule`).
    rule: Option<String>,
}

impl TableKey {
    fn is_as(&self, primary: bool, columns: &[String], nulls_equal: bool, rule: Option<&str>) -> bool {
        self.primary == primary
            && self.rule.as_deref() == rule
            && self.nulls_equal == nulls_equal
            && self.columns.len() == columns.len()
            && self.columns.iter().zip(columns).all(|(a, b)| a.eq_ignore_ascii_case(b))
    }
}

/// The primary key and the UNIQUE constraints of `table`.
fn keys_of(database: &Database, table: &str) -> Vec<TableKey> {
    use crate::core::rql::unique_key;
    let Some(view) = database.schema_view(table) else { return Vec::new() };
    let schema = view.schema();
    let mut keys: Vec<TableKey> = Vec::new();
    if let Some(key) = unique_key::primary_key_of(schema) {
        keys.push(TableKey { name: key.name, columns: key.columns, primary: true, nulls_equal: false, rule: None });
    }
    let named = schema
        .unique_keys
        .iter()
        .filter(|k| !k.is_deleted && !k.is_index())
        .map(|k| (k.name.clone(), k.columns.clone(), k.nulls_equal, exclusion::rule(k)));
    let inline = schema
        .fields
        .iter()
        .filter(|f| !f.is_deleted && f.is_unique)
        .map(|f| (unique_key::implicit_key_name(&schema.name, &f.name), vec![f.name.clone()], false, None));
    for (name, columns, nulls_equal, rule) in named.chain(inline) {
        // (A primary key declared with its column is marked unique too.)
        let is_primary = keys.first().is_some_and(|k| k.primary && (k.name.eq_ignore_ascii_case(&name) || k.is_as(true, &columns, false, rule.as_deref())));
        if !is_primary {
            keys.push(TableKey { name, columns, primary: false, nulls_equal, rule });
        }
    }
    keys
}

/// The table and the key of `ALTER TABLE t ADD [CONSTRAINT k] PRIMARY KEY |
/// UNIQUE (…) | EXCLUDE …`; `None` for a statement that is not that alone.
fn added_key(stmt: &str) -> Option<(String, crate::core::rql::unique_key::UniqueKey)> {
    use crate::core::rql::lexer_alter::{AlterAction, parse_alter_table_actions};
    use crate::core::sql_scan::contains_ignore_ascii_case;
    if ![b"PRIMARY KEY".as_slice(), b"UNIQUE", b"EXCLUDE"].iter().any(|word| contains_ignore_ascii_case(stmt, word)) {
        return None;
    }
    let text = crate::core::rql::lexer_s1::strip_sql_comments(stmt);
    let actions = parse_alter_table_actions(&crate::core::sql_scan::fold_core_statement(&text)).ok()?;
    let [one] = actions.as_slice() else { return None };
    let AlterAction::ConstraintClause { drop: false, description } = &one.action else { return None };
    let (clause, _) = crate::core::rql::unique_key::strip_if_not_exists(description);
    // (An exclusion's expressions are read as the columns that keep them.)
    let key = match exclusion::parse(&clause, &one.table_name).ok()? {
        Some(read) => read.key,
        None => crate::core::rql::unique_key::parse_clause(description, &one.table_name).ok()??,
    };
    (!key.is_index()).then(|| (one.table_name.clone(), key))
}

/// `theirs`, the parent's `ALTER TABLE` `stmt` as `partition` is given it,
/// with each constraint it drops named as the partition names it: one a
/// dump restored or that was there before `ATTACH` has a name of its own.
/// One the partition does not have is passed over; whether there is one of
/// the name is the parent's to say.
fn drops_their_own(database: &Database, stmt: &str, theirs: String, parent: &str, partition: &str) -> String {
    let dropped = dp::dropped_constraints(stmt);
    if dropped.is_empty() {
        return theirs;
    }
    let (above, own) = (keys_of(database, parent), keys_of(database, partition));
    // Its checks and its foreign keys.
    let checks: Vec<String> = database.schema_view(partition).map_or_else(Vec::new, |view| {
        let schema = view.schema();
        let foreign = schema.foreign_keys.iter().filter(|f| !f.is_deleted).map(|f| f.name.clone());
        schema.checks.iter().filter(|c| !c.is_deleted).map(|c| c.name.clone()).chain(foreign).collect()
    });
    let mut out = theirs;
    let written = dp::dropped_constraints(&out);
    for ((name, _, _), (carried, span, if_exists)) in dropped.iter().zip(written).rev() {
        let key = above.iter().find(|k| k.name.eq_ignore_ascii_case(name));
        let has = |n: &str| own.iter().any(|k| k.name.eq_ignore_ascii_case(n)) || checks.iter().any(|c| c.eq_ignore_ascii_case(n));
        let called = if has(&carried) {
            carried
        } else if let Some(k) = key.and_then(|key| own.iter().find(|k| k.is_as(key.primary, &key.columns, key.nulls_equal, key.rule.as_deref()))) {
            k.name.clone()
        } else if key.is_none() && checks.iter().any(|c| c.eq_ignore_ascii_case(name)) {
            name.clone()
        } else {
            carried
        };
        let condition = if if_exists { "" } else { "IF EXISTS " };
        out.replace_range(span, &format!("{condition}{}", quote_ident(&called)));
    }
    out
}

/// `ALTER TABLE ONLY partition ADD CONSTRAINT … PRIMARY KEY | UNIQUE (…)`, or `EXCLUDE …`, of
/// a key the partition already has from its parent, as a dump writes it
/// beside the parent's: the key takes the name. `Ok(false)` for any other
/// statement.
pub(super) async fn restored_partition_key<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    stmt: &str,
) -> io::Result<bool>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let Some((table, key)) = added_key(stmt) else {
        return Ok(false);
    };
    let Ok(Some(parent)) = dp::parent_of(database, &table, state.current_tx()).await else {
        return Ok(false);
    };
    // A parallel restore adds the parent's key at the same moment, which
    // gives the partition one: what it has is read once that is done.
    if let Err((code, message)) = lock_parent(database, &parent, TableMode::AccessShare).await {
        fail_statement(state, stream, &code, &message).await?;
        return Ok(true);
    }
    let rule = exclusion::rule(&key);
    let same = |k: &TableKey| k.is_as(key.primary, &key.columns, key.nulls_equal, rule.as_deref());
    let Some(held) = keys_of(database, &table).into_iter().find(|k| same(k)) else {
        return Ok(false);
    };
    if !keys_of(database, &parent).iter().any(same) {
        return Ok(false);
    }
    if read_only(state) {
        fail_statement(state, stream, "25006", &read_only_message("ALTER TABLE")).await?;
        return Ok(true);
    }
    if state.role_rights()
        && let Some((code, message)) = privilege_statements::check(database, state, stmt).await
    {
        fail_statement(state, stream, code, &message).await?;
        return Ok(true);
    }
    if !held.name.eq_ignore_ascii_case(&key.name) {
        let rename =
            format!("ALTER TABLE {} RENAME CONSTRAINT {} TO {}", quote_ident(&table), quote_ident(&held.name), quote_ident(&key.name));
        if let Err((code, message)) = Box::pin(run_plain(database, state, &rename, true)).await? {
            fail_statement(state, stream, &code, &message).await?;
            return Ok(true);
        }
    }
    send_command_complete(stream, "ALTER TABLE").await?;
    Ok(true)
}

/// `ALTER INDEX above ATTACH PARTITION own`, which a dump ends an index of
/// a partitioned table with. A partition's indexes are its parent's here
/// from the start, so the two are looked up and nothing is changed.
pub(super) async fn attach_index<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    above: &str,
    own: &str,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let shown = crate::core::sql_scan::shown_spaces;
    let indexes = Box::pin(crate::core::rql::catalog_model::table_index_names(database, state.current_tx())).await;
    let table_of = |index: &str| {
        let found = indexes.iter().find(|(_, name)| shown(name) == shown(index));
        found.or_else(|| indexes.iter().find(|(_, name)| shown(name).eq_ignore_ascii_case(&shown(index)))).map(|(table, _)| table.clone())
    };
    let (Some(parent), Some(partition)) = (table_of(above), table_of(own)) else {
        let missing = if table_of(above).is_none() { above } else { own };
        return fail_statement(state, stream, "42P01", &format!("relation \"{}\" does not exist", shown(missing))).await;
    };
    let of = match dp::parent_of(database, &partition, state.current_tx()).await {
        Ok(of) => of,
        Err(message) => return fail_statement(state, stream, sqlstate_for(&message), &message).await,
    };
    if !of.is_some_and(|of| of.eq_ignore_ascii_case(&parent)) {
        let message = format!("cannot attach index \"{}\" as a partition of index \"{}\"", shown(own), shown(above));
        return fail_statement(state, stream, "42P17", &message).await;
    }
    send_command_complete(stream, "ALTER INDEX").await
}

async fn carry_ddl(
    database: &Arc<Database>,
    state: &mut SessionState,
    stmt: &str,
    ddl: &ParentDdl,
    loaded: &Loaded,
) -> io::Result<Result<String, Failure>> {
    let parent = &loaded.parent;
    let stmt = stmt.trim().trim_end_matches(';').trim_end();
    let truncate = matches!(ddl, ParentDdl::Truncate { .. });
    let alters = matches!(ddl, ParentDdl::Alter { .. });
    let partitions = loaded.partition_names();
    // Before it, so each partition has the identity a `DROP IDENTITY` drops.
    if alters && let Err(e) = share_counters(database, state, &parent.name, &partitions, &[]).await? {
        return Ok(Err(e));
    }
    let key = if alters { added_key(stmt) } else { None };
    // One statement empties them all where a foreign key names the table: a
    // partition emptied alone would leave rows of another that reference it.
    if truncate && !database.referencing_keys(&parent.name).is_empty() {
        let with = match crate::core::rql::truncate::parse(stmt) {
            Some(Ok(t)) => (if t.restart_identity { " RESTART IDENTITY" } else { "" }, if t.cascade { " CASCADE" } else { "" }),
            _ => ("", ""),
        };
        let sql = format!("TRUNCATE TABLE {}{}{}", quote_ident(&parent.name), with.0, with.1);
        return Ok(run_plain(database, state, &sql, false).await?.map(|_| "TRUNCATE TABLE".to_string()));
    }
    let said = crate::core::notice::kept();
    for partition in &parent.partitions {
        // A partition that has the key keeps its own, as in PostgreSQL.
        if let Some((_, key)) = &key
            && keys_of(database, &partition.name).iter().any(|k| k.is_as(key.primary, &key.columns, key.nulls_equal, exclusion::rule(key).as_deref()))
        {
            continue;
        }
        let theirs = if truncate {
            format!("TRUNCATE TABLE {}", quote_ident(&partition.name))
        } else {
            let theirs = dp::retarget(&dp::without_identity_options(stmt), &parent.name, &partition.name);
            if alters { drops_their_own(database, stmt, theirs, &parent.name, &partition.name) } else { theirs }
        };
        if let Err(e) = run_plain(database, state, &theirs, !truncate).await? {
            return Ok(Err(e));
        }
        crate::core::notice::forget_since(said);
    }
    if truncate {
        // The counters are the parent's, which holds no rows: restarted once
        // every partition is empty.
        if matches!(crate::core::rql::truncate::parse(stmt), Some(Ok(t)) if t.restart_identity) {
            let sql = format!("TRUNCATE TABLE {} RESTART IDENTITY", quote_ident(&parent.name));
            if let Err(e) = run_plain(database, state, &sql, false).await? {
                return Ok(Err(e));
            }
        }
        return Ok(Ok("TRUNCATE TABLE".to_string()));
    }
    let tag = match run_plain(database, state, stmt, true).await? {
        Ok(tag) => tag,
        Err(e) => return Ok(Err(e)),
    };
    if alters {
        // A column this statement made count, counting for all of them.
        let made: Vec<String> = match database.schema_view(&parent.name) {
            Some(view) => {
                view.schema().defaults.iter().filter(|d| !loaded.schema.defaults.contains(d)).map(|d| d.column.clone()).collect()
            }
            None => Vec::new(),
        };
        if let Err(e) = share_counters(database, state, &parent.name, &partitions, &made).await? {
            return Ok(Err(e));
        }
    }
    if alters
        && let Some(view) = database.schema_view(&parent.name)
    {
        let found = unique_without_key(view.schema(), &parent.keys);
        drop(view);
        if let Some(refusal) = found {
            return Ok(Err(refusal));
        }
    }
    // A key, an index or a JSON column added where the partitions are to
    // become column-only. (A table that has one already is altered as before.)
    if let Some(options) = &parent.analytics
        && column_only_refusal(options, &loaded.schema, &parent.name).is_none()
        && let Some(view) = database.schema_view(&parent.name)
    {
        let refusal = column_only_refusal(options, view.schema(), &parent.name);
        drop(view);
        if let Some(e) = refusal {
            return Ok(Err(e));
        }
    }
    let mut recipe = parent.recipe.clone();
    // An owner is not part of what a partition is made from.
    if !changes_owner(stmt) {
        recipe.push(stmt.to_string());
    }
    if let Err(e) = dp::store_recipe(database, &parent.name, &recipe, state.current_tx()).await {
        return Ok(Err(engine(e)));
    }
    let tag = if tag.is_empty() {
        if matches!(ddl, ParentDdl::CreateIndex { .. }) { "CREATE INDEX".to_string() } else { "ALTER TABLE".to_string() }
    } else {
        tag
    };
    Ok(Ok(tag))
}

/// The permanent table `name`, as a statement that is still to be read for
/// the session's temporary tables writes it.
fn permanent(state: &SessionState, name: &str) -> String {
    let shadowed = state.temp_tables.iter().any(|t| t.name.eq_ignore_ascii_case(name));
    format!("{}{}", if shadowed { "public." } else { "" }, quote_ident(name))
}

/// `DROP TABLE` naming a parent, as the `DROP TABLE` of its partitions and
/// then itself: PostgreSQL drops a parent's partitions with it. `None` for
/// any other statement. A temporary table is under its real name in `stmt`,
/// and names no parent.
pub(super) async fn widen_drop(database: &Arc<Database>, state: &SessionState, stmt: &str) -> Option<String> {
    let head = stmt.trim_start().as_bytes();
    if !(head.len() > 4 && head[..4].eq_ignore_ascii_case(b"DROP")) || !database.has_table(dp::PART_TABLE) {
        return None;
    }
    let crate::core::rql::views::TableDdl::Drop { names, if_exists, cascade } = crate::core::rql::views::table_ddl(stmt)? else {
        return None;
    };
    if !dp::may_name_a_parent(database, stmt).await {
        return None;
    }
    let mut all: Vec<String> = Vec::new();
    let mut widened = false;
    for name in &names {
        if let Ok(Some(loaded)) = load(database, state, name).await {
            for partition in &loaded.parent.partitions {
                if !all.iter().chain(names.iter()).any(|n| n.eq_ignore_ascii_case(&partition.name)) {
                    all.push(partition.name.clone());
                    widened = true;
                }
            }
        }
        all.push(name.clone());
    }
    widened.then(|| {
        format!(
            "DROP TABLE {}{}{}",
            if if_exists { "IF EXISTS " } else { "" },
            all.iter().map(|n| permanent(state, n)).collect::<Vec<_>>().join(", "),
            if cascade { " CASCADE" } else { "" }
        )
    })
}

/// Takes ACCESS EXCLUSIVE on every name a `DROP TABLE` has, the parents
/// first and then the other tables, the order every statement on a parent
/// locks in: while it waits for a reader it holds nothing that reader needs.
/// The foreign keys onto the parent of a partition that goes alone go first
/// with `cascade`, or refuse the statement.
pub(super) async fn lock_dropped(
    database: &Arc<Database>,
    state: &mut SessionState,
    names: &[String],
    cascade: bool,
) -> io::Result<Result<(), Failure>> {
    if database.has_table(dp::PART_TABLE)
        && let Err(e) = keys_onto_dropped(database, state, names, cascade).await?
    {
        return Ok(Err(e));
    }
    if let Err(e) = lock_dropped_names(database, state, names).await {
        return Ok(Err(e));
    }
    if !database.has_table(dp::PART_TABLE) {
        return Ok(Ok(()));
    }
    // A partition made while this waited for its name has such keys too.
    keys_onto_dropped(database, state, names, cascade).await
}

/// The foreign keys that name the parent of a partition among `names`, which
/// goes without that parent: the rows that reference it would be left without
/// theirs. With `cascade` the keys are dropped, as in PostgreSQL.
async fn keys_onto_dropped(
    database: &Arc<Database>,
    state: &mut SessionState,
    names: &[String],
    cascade: bool,
) -> io::Result<Result<(), Failure>> {
    let listed = |table: &str| names.iter().any(|n| n.eq_ignore_ascii_case(table));
    for name in names {
        if dp::is_no_partition(database, name) {
            continue;
        }
        let parent = match dp::parent_of(database, name, state.current_tx()).await {
            Ok(Some(parent)) if !listed(&parent) => parent,
            Ok(_) => continue,
            Err(e) => return Ok(Err(engine(e))),
        };
        let mut dropped: Vec<(String, String)> = Vec::new();
        loop {
            // A partitioned table's own first: its partitions' go with it.
            let mut keys = database.referencing_keys(&parent);
            keys.retain(|(child, fk)| !fk.is_deleted && !listed(child));
            let at = keys.iter().position(|(child, _)| database.declared_partitions.contains(child)).unwrap_or(0);
            let Some((child, fk)) = keys.get(at) else { break };
            let key = (child.clone(), fk.name.clone());
            if !cascade || dropped.contains(&key) {
                return Ok(Err(refuse(
                    "2BP01",
                    format!(
                        "cannot drop table {name} because other objects depend on it: constraint {} on table {child} depends on \
                         table {name} (HINT: use DROP ... CASCADE to drop the constraint too, or detach it from \"{parent}\" first)",
                        fk.name
                    ),
                )));
            }
            crate::core::notice::push("NOTICE", "00000", format!("drop cascades to constraint {} on table {child}", fk.name));
            let sql = format!("ALTER TABLE {} DROP CONSTRAINT {}", quote_ident(child), quote_ident(&fk.name));
            let resolved = state.names_resolved;
            let ran = Box::pin(run_internal_ddl(database, state, &sql)).await;
            state.names_resolved = resolved;
            if let Err(e) = ran? {
                return Ok(Err(engine(e)));
            }
            dropped.push(key);
        }
    }
    Ok(Ok(()))
}

/// What belongs to a table (its owner, its place among the partitions) goes
/// before the table does, so its name is locked before that: also in a
/// block, and one no table has yet. A `CREATE` that was not committed was
/// waited for only by the drop itself: the table went, and what was
/// committed with it stayed, a partition that is listed and is not there.
async fn lock_dropped_names(database: &Arc<Database>, state: &SessionState, names: &[String]) -> Result<(), Failure> {
    let (parents, mut others): (Vec<&String>, Vec<&String>) =
        names.iter().partition(|n| database.has_table(n) && database.declared_partitions.contains(n));
    others.sort_unstable();
    for name in &parents {
        lock_parent(database, name, TableMode::AccessExclusive).await?;
    }
    // A partition made since the statement was written out (`widen_drop`)
    // would outlive its parent as a table of its own.
    for name in &parents {
        let made = dp::partition_names(database, name, state.current_tx());
        let made = crate::core::rql::statement_snapshot::under(as_of_now(database, state), made).await.map_err(engine)?;
        if made.iter().any(|p| !names.iter().any(|n| n.eq_ignore_ascii_case(p))) {
            return Err(refuse("40001", &format!("a partition of \"{name}\" was made while its DROP waited; run it again")));
        }
    }
    for name in others {
        lock_parent(database, name, TableMode::AccessExclusive).await?;
        // Under a snapshot from before the wait its row is not seen, and
        // would stay.
        if let Some(tx) = state.current_tx()
            && database.has_table(dp::PART_TABLE)
            && !dp::is_no_partition(database, name)
        {
            let now = dp::parent_of(database, name, Some(tx));
            let now = crate::core::rql::statement_snapshot::under(as_of_now(database, state), now).await.map_err(engine)?;
            if now.is_some() && dp::parent_of(database, name, Some(tx)).await.map_err(engine)?.is_none() {
                return Err(refuse("40001", format!("the partition \"{name}\" was made while its DROP waited; run it again")));
            }
        }
    }
    Ok(())
}

/// After a table DDL statement ran: a dropped table's catalogue rows go,
/// and a renamed one's follow it.
pub(super) async fn after_table_ddl(database: &Arc<Database>, tx: Option<TxId>, ddl: &crate::core::rql::views::TableDdl) {
    use crate::core::rql::views::TableDdl;
    #[cfg(feature = "columnar")]
    crdb::after_table_ddl(database, tx, ddl).await;
    #[cfg(feature = "columnar")]
    settling::after_table_ddl(database, tx, ddl).await;
    if !database.has_table(dp::PART_TABLE) {
        return;
    }
    let done = match ddl {
        TableDdl::Alter { name, rename_to: Some(to) } => match dp::rename(database, name, to, tx).await {
            Ok(()) => dp::remade(database, to, tx).await,
            Err(e) => Err(e),
        },
        TableDdl::Create { name, .. } => dp::remade(database, name, tx).await,
        _ => Ok(()),
    };
    if let Err(e) = done {
        crate::core::notice::push("WARNING", "01000", format!("the partition catalogue did not follow the statement: {e}"));
    }
}

/// After a parent's rename: the counters of its `SERIAL` and identity columns
/// take its new name, as a plain table's do (`sequence::follow_rename`). The
/// engine leaves them, since the partitions read them too, and a table made
/// under the old name then numbered its rows from the same counter.
pub(super) async fn counters_follow_rename(database: &Arc<Database>, state: &mut SessionState, ddl: &crate::core::rql::views::TableDdl) {
    use crate::core::rql::{column_default, sequence, sequence_catalog};
    let crate::core::rql::views::TableDdl::Alter { name: from, rename_to: Some(to) } = ddl else {
        return;
    };
    if !database.has_table(dp::PART_TABLE) {
        return;
    }
    let Ok(Some(loaded)) = load(database, state, to).await else {
        return;
    };
    // A sequence made by CREATE SEQUENCE keeps its name.
    if database.has_table(sequence_catalog::SEQUENCE_TABLE) && sequence_catalog::ensure_loaded(database).await.is_err() {
        return;
    }
    if Box::pin(crate::core::rql::serial_records::ensure_loaded(database)).await.is_err() {
        return;
    }
    let mut tables = vec![to.clone()];
    tables.extend(loaded.partition_names());
    let own: std::collections::HashSet<String> = sequence::named_by(&loaded.schema.defaults).collect();
    let mut elsewhere: std::collections::HashSet<String> =
        sequence::explicit_all(database.id).into_iter().map(|(name, _)| name.to_ascii_lowercase()).collect();
    database.each_schema(|table, schema| {
        let family = tables.iter().any(|t| t.eq_ignore_ascii_case(table));
        elsewhere.extend(sequence::named_by(&schema.defaults).filter(|name| !family || !own.contains(name)));
    });
    let mut moves = sequence::follow_rename(from, to, &loaded.schema.defaults, &elsewhere);
    // One is written as an identity's for a moment (`move_counter`), whose
    // record holds a name this long.
    moves.retain(|(entry, _, _)| entry.expression.len() <= column_default::MAX_IDENTITY_EXPRESSION_LEN);
    if moves.is_empty() {
        return;
    }
    let carried = Box::pin(crate::core::rql::serial_records::carry(database, &moves)).await;
    let moved = match carried {
        Ok(()) => move_counters(database, state, &tables, &moves).await,
        Err(e) => Ok(Err((sqlstate_for(&e).to_string(), e))),
    };
    let failed = match moved {
        Ok(Ok(())) => return,
        Ok(Err((_, message))) => message,
        Err(e) => e.to_string(),
    };
    crate::core::notice::push(
        "WARNING",
        "01000",
        format!("the sequences of \"{to}\" kept the names they had before its rename: {failed}"),
    );
}

/// [`move_counter`] for each of `moves`, all of them or none.
async fn move_counters(
    database: &Arc<Database>,
    state: &mut SessionState,
    tables: &[String],
    moves: &[(crate::core::rql::column_default::ColumnDefault, String, String)],
) -> io::Result<Result<(), Failure>> {
    let own_block = match begin_own(database, state).await? {
        Ok(own) => own,
        Err(e) => return Ok(Err(e)),
    };
    let mut result = Ok(());
    for (entry, old, new) in moves {
        result = move_counter(database, state, tables, entry, old, new).await?;
        if result.is_err() {
            break;
        }
    }
    if own_block {
        let ended = Box::pin(super::end_own_block(database, state, result.is_ok())).await;
        if result.is_ok()
            && let Err((code, message)) = ended
        {
            result = Err((code.to_string(), message));
        }
    }
    Ok(result)
}

/// Has every table of `tables`, a parent and then its partitions, that
/// numbers `entry`'s column from the counter `old` do so from `new`, and
/// moves the counter there.
async fn move_counter(
    database: &Arc<Database>,
    state: &mut SessionState,
    tables: &[String],
    entry: &crate::core::rql::column_default::ColumnDefault,
    old: &str,
    new: &str,
) -> io::Result<Result<(), Failure>> {
    use crate::core::rql::column_default::{expression_for, identity_of, IdentityKind};
    use crate::core::rql::sequence;
    // The tables that read it, each with the kind of its identity column.
    let mut readers: Vec<(&String, Option<IdentityKind>)> = Vec::new();
    for table in tables {
        let Some(view) = database.schema_view(table) else { continue };
        let theirs = &view.schema().defaults;
        let read = expression_for(&entry.column, theirs).and_then(sequence::parse_nextval);
        if read.is_some_and(|read| read.eq_ignore_ascii_case(old)) {
            readers.push((table, identity_of(&entry.column, theirs)));
        }
    }
    let alter = |table: &str, change: &str| {
        format!("ALTER TABLE {} ALTER COLUMN {} {change}", quote_ident(table), quote_ident(&entry.column))
    };
    let mut statements: Vec<String> = Vec::new();
    // `DEFAULT nextval('…')` takes only a sequence that some column reads, so
    // the first column to read this one does so as an identity column, until
    // the others do.
    let identity = |kind: IdentityKind| {
        let kind = if kind == IdentityKind::Always { "ALWAYS" } else { "BY DEFAULT" };
        format!("SET GENERATED {kind} SEQUENCE NAME {}", quote_ident(new))
    };
    let mut plain: Vec<&String> = Vec::new();
    for (table, kind) in &readers {
        match kind {
            Some(kind) => statements.push(alter(table, &identity(*kind))),
            None => plain.push(*table),
        }
    }
    if let Some((first, rest)) = plain.split_first() {
        let default = format!("SET DEFAULT {}", entry.expression);
        let seeded = !statements.is_empty();
        if !seeded {
            // Read by one table alone, it went with the rename.
            if rest.is_empty() {
                return Ok(Ok(()));
            }
            statements.push(alter(first, &identity(IdentityKind::ByDefault)));
        }
        statements.extend(rest.iter().map(|table| alter(table, &default)));
        if !seeded {
            statements.push(alter(first, "DROP IDENTITY"));
        }
        statements.push(alter(first, &default));
    }
    for sql in &statements {
        if let Err(e) = by_the_server(run_plain(database, state, sql, true)).await? {
            return Ok(Err(e));
        }
    }
    sequence::rename_in(database.id, old, new, state.current_tx().map(|tx| database.transactions.top_level(tx)));
    // Onto itself, which forgets which tables it was raised above: a
    // statement here may have asked for it while only one of them read it.
    sequence::rename(database.id, new, new);
    Ok(Ok(()))
}

/// `ALTER TABLE t DROP PARTITIONS OLDER THAN '…'` as the `DROP TABLE` it
/// runs as; `None` for any other statement.
pub(super) async fn drop_older(database: &Arc<Database>, state: &SessionState, stmt: &str) -> Option<String> {
    let head = stmt.trim_start().as_bytes();
    if !(head.len() > 5 && head[..5].eq_ignore_ascii_case(b"ALTER")) || !database.has_table(dp::PART_TABLE) {
        return None;
    }
    analytics::as_drop(database, state, stmt).await
}

/// `COPY` of a parent: `TO` reads it as a query does; `FROM` writes it as
/// `INSERT`s, each routed to the partitions of its rows.
pub(super) async fn copy_of_parent(
    database: &Arc<Database>,
    state: &SessionState,
    copy: &mut copy::Copy,
) -> Result<(), Failure> {
    let Some(table) = copy.table.clone() else {
        return Ok(());
    };
    if !database.declared_partitions.contains(&table) {
        return Ok(());
    }
    let Some(loaded) = load(database, state, &table).await? else {
        return Ok(());
    };
    // A column file is written from the table by its name, its partitions one
    // after another (`crdb::copy_out`).
    if copy.from || copy.crdb.is_some() {
        return Ok(());
    }
    let columns = if copy.columns.is_empty() {
        loaded.fields.iter().map(|f| quote_ident(&f.name)).collect::<Vec<_>>().join(", ")
    } else {
        copy.columns.iter().map(|c| quote_ident(c)).collect::<Vec<_>>().join(", ")
    };
    copy.query = Some(format!("SELECT {columns} FROM {}", quote_ident(&loaded.parent.name)));
    copy.table = None;
    Ok(())
}

// ---------------------------------------------------------------------------
// Reads and writes
// ---------------------------------------------------------------------------

/// What a statement that names a parent becomes.
pub(super) enum Rewrite {
    /// It names none, or reads only parents with nothing to read.
    Unchanged,
    /// One statement, in place of it.
    Text(String),
    /// Several, run in one block; the first `counted` statements' counts
    /// add up under `verb` (the rest move rows a key `UPDATE` sent to
    /// another partition, and are not the statement's own).
    Many { statements: Statements, verb: &'static str, counted: usize },
}

/// The statements of a [`Rewrite::Many`].
#[derive(Default)]
pub(super) struct Statements {
    texts: Vec<String>,
    /// For an `INSERT … RETURNING`, which of its rows each one writes: they
    /// are answered in the order they were given, whatever partition took
    /// them. Empty for any other statement.
    rows: Vec<Vec<u32>>,
    /// For an `INSERT`, the partitioned table and the partitions written.
    tables: Vec<String>,
    /// For an `INSERT`, the partition each text writes.
    into: Vec<String>,
    /// What each is held to as the write of a view (`view_writes`).
    pub(super) through: Option<std::sync::Arc<super::view_writes::Through>>,
    /// What of the statement sees the rows written so far.
    pub(super) goes: super::trigger_exec::AsItGoes,
    /// What was taken out of the text of each ([`super::trigger_exec::LaterCalls`]).
    pub(super) later: Option<super::trigger_exec::LaterCalls>,
    /// The memory the texts were given.
    _room: crate::core::large_memory::Growth,
}

impl From<Vec<String>> for Statements {
    fn from(texts: Vec<String>) -> Self {
        Statements { texts, ..Default::default() }
    }
}

/// The constraints a statement's `WHERE` puts on the key columns, each one
/// this module can read; a conjunct it cannot read narrows nothing.
fn constraints(loaded: &Loaded, conjuncts: &[lock_set::KeyConjunct]) -> Vec<KeyConstraint> {
    conjuncts
        .iter()
        .filter_map(|c| {
            let at = loaded.parent.keys.iter().position(|k| c.column.eq_ignore_ascii_case(k))?;
            let kind = loaded.kinds[at];
            // Its rows were placed without the value (a table made before
            // such a key was refused): they may be in any partition.
            if loaded.generated_key(c.column.as_str()) {
                return None;
            }
            // Nor does its bytes' place say where its equals are.
            if !crate::core::rql::collation::of(&c.column, &loaded.schema.fields).is_binary() {
                return None;
            }
            if !(kind.ordered() || c.op == "=") {
                return None;
            }
            let text = if c.negative { format!("-{}", c.literal) } else { c.literal.clone() };
            let inner = dp::plain_literal(&text)??;
            if kind == Kind::Timestamp
                && matches!(&c.wrapper, lock_set::Wrapper::Cast(to) if to == "timestamptz")
                && !crate::core::session_zone::current().is_utc()
            {
                let Some(Scalar::Instant(us)) = compared_instant(Kind::TimestampTz, Kind::TimestampTz, &inner) else {
                    return None;
                };
                return Some(wall_constraints(at, c.op, us));
            }
            let value = match &c.wrapper {
                lock_set::Wrapper::None if matches!(kind, Kind::TimestampTz | Kind::Timestamp) => compared_instant(kind, kind, &inner),
                lock_set::Wrapper::None => read_plain(kind, &inner),
                // An instant whatever the session: seconds since the epoch.
                // Only against a `timestamptz` key, which compares instants
                // (a `timestamp` key would compare the session's local time).
                lock_set::Wrapper::ToTimestamp if kind == Kind::TimestampTz => epoch_seconds(&inner).map(Scalar::Instant),
                lock_set::Wrapper::ToTimestamp => None,
                // A literal cast to the key's own type is the literal, read
                // as the key reads it.
                lock_set::Wrapper::Cast(to) if matches!(kind, Kind::TimestampTz | Kind::Timestamp) => match to.as_str() {
                    "timestamptz" => compared_instant(kind, Kind::TimestampTz, &inner),
                    "timestamp" => compared_instant(kind, Kind::Timestamp, &inner),
                    "date" => compared_instant(kind, Kind::Date, &inner),
                    _ => None,
                },
                lock_set::Wrapper::Cast(to) => {
                    let same = match kind {
                        Kind::TimestampTz | Kind::Timestamp => false,
                        Kind::Date => to == "date",
                        Kind::Int => matches!(to.as_str(), "int" | "int2" | "int4" | "int8" | "integer" | "bigint" | "smallint"),
                        Kind::Text => to == "text",
                        Kind::Padded => matches!(to.as_str(), "text" | "bpchar"),
                        Kind::Uuid => to == "uuid",
                        Kind::Numeric => matches!(to.as_str(), "numeric" | "decimal"),
                        Kind::Double => to == "float8",
                        Kind::Time => to == "time",
                        Kind::Bytes => to == "bytea",
                    };
                    if same { read_plain(kind, &inner) } else { None }
                }
            };
            value.map(|v| [Some((at, c.op, v)), None])
        })
        .flatten()
        .flatten()
        .collect()
}

/// `to_timestamp`'s argument as microseconds since the epoch: a whole or
/// decimal number of seconds, as written. `None` for anything else, and for
/// a fraction finer than a microsecond (the engine rounds it; not read here).
fn epoch_seconds(number: &str) -> Option<i64> {
    let t = number.trim();
    let (negative, t) = match t.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, t),
    };
    let (whole, fraction) = t.split_once('.').unwrap_or((t, ""));
    if whole.is_empty() || whole.len() > 12 || fraction.len() > 6 || !whole.bytes().chain(fraction.bytes()).all(|b| b.is_ascii_digit()) {
        return None;
    }
    let mut micros = whole.parse::<i64>().ok()?.checked_mul(1_000_000)?;
    if !fraction.is_empty() {
        micros += format!("{fraction:0<6}").parse::<i64>().ok()?;
    }
    Some(if negative { -micros } else { micros })
}

/// Whether `stmt` names `name` as a qualifier (`name.column`) outside the
/// bytes of `target`.
fn qualifies_with(stmt: &str, name: &str, target: &std::ops::Range<usize>) -> bool {
    let (toks, spans) = lock_set::tokens_spanned(stmt);
    toks.iter().enumerate().any(|(i, t)| match t {
        Tok::Word { text, quoted } => {
            toks.get(i + 1) == Some(&Tok::Punct('.'))
                && !(spans[i].start >= target.start && spans[i].end <= target.end)
                && lock_set::word_text(text, *quoted).eq_ignore_ascii_case(name)
        }
        _ => false,
    })
}

/// The columns an `UPDATE` assigns.
fn assigned_columns(stmt: &str) -> Vec<String> {
    let (toks, _) = lock_set::tokens_spanned(stmt);
    let Some(set) = (0..toks.len()).find(|&i| lock_set::is_kw(&toks[i], "SET") && lock_set::depth_at(&toks, i) == 0) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    let mut at = set + 1;
    let mut depth = 0usize;
    let mut start_of_item = true;
    while at < toks.len() {
        match &toks[at] {
            Tok::Punct('(') => {
                if start_of_item && depth == 0 {
                    // `(a, b) = (…)`.
                    let close = lock_set::past_parens(&toks, at);
                    for t in &toks[at..close.min(toks.len())] {
                        if let Tok::Word { text, quoted } = t {
                            out.push(lock_set::word_text(text, *quoted));
                        }
                    }
                    at = close;
                    start_of_item = false;
                    continue;
                }
                depth += 1;
            }
            Tok::Punct(')') => depth = depth.saturating_sub(1),
            Tok::Punct(',') if depth == 0 => {
                start_of_item = true;
                at += 1;
                continue;
            }
            t @ Tok::Word { text, quoted } if depth == 0 => {
                if lock_set::is_kw(t, "WHERE") || lock_set::is_kw(t, "FROM") || lock_set::is_kw(t, "RETURNING") {
                    break;
                }
                if start_of_item {
                    // `column`, or `alias.column`.
                    let name = match (toks.get(at + 1), toks.get(at + 2)) {
                        (Some(Tok::Punct('.')), Some(Tok::Word { text, quoted })) => lock_set::word_text(text, *quoted),
                        _ => lock_set::word_text(text, *quoted),
                    };
                    out.push(name);
                }
            }
            _ => {}
        }
        start_of_item = false;
        at += 1;
    }
    out
}

/// Those of `searched` that `loaded` has, as items of a select list.
fn companions_read<'a>(loaded: &'a Loaded, searched: &'a [String]) -> impl Iterator<Item = String> + 'a {
    searched.iter().filter_map(|name| {
        let field = loaded.schema.fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(name))?;
        let (_, kind) = crate::core::search::companion_of(&field.name)?;
        Some(crate::core::search::sql::companion_item(None, &field.name, kind))
    })
}

/// The partitions' rows as one relation: `partitions` read one after the
/// other, each filtered by `condition` when the statement's own `WHERE`
/// can be applied to each (it is applied again outside).
/// `named` are the columns the statement reads, every one when not known;
/// `searched` the companions of its `search_text` columns it reads beside
/// them (`search::sql::named_companions`), which the rows carry too.
fn union_of(
    loaded: &Loaded,
    partitions: &[&Partition],
    alias: &str,
    condition: Option<&str>,
    named: Option<&[&str]>,
    searched: &[String],
) -> String {
    let columns = loaded
        .fields
        .iter()
        .filter(|f| named.is_none_or(|n| n.contains(&f.name.as_str())))
        .map(|f| quote_ident(&f.name))
        .chain(companions_read(loaded, searched))
        .collect::<Vec<_>>()
        .join(", ");
    let branches: Vec<String> = partitions
        .iter()
        .map(|p| match condition {
            Some(condition) => format!("SELECT {columns} FROM {} AS {alias} WHERE {condition}", quote_ident(&p.name)),
            None => format!("SELECT {columns} FROM {}", quote_ident(&p.name)),
        })
        .collect();
    format!("({})", branches.join(" UNION ALL "))
}

/// [`union_of`] for a statement that asks which partition a row is in: each
/// one's rows have its `tableoid` beside them (`table_oids`).
fn union_with_oids(
    loaded: &Loaded,
    partitions: &[&str],
    alias: &str,
    condition: Option<&str>,
    named: Option<&[&str]>,
    searched: &[String],
) -> String {
    use super::table_oids::{READ_NAME, READ_OID, of_table, values_of};
    let columns = loaded
        .fields
        .iter()
        .filter(|f| named.is_none_or(|n| n.contains(&f.name.as_str())))
        .map(|f| quote_ident(&f.name))
        .chain(companions_read(loaded, searched))
        .collect::<Vec<_>>()
        .join(", ");
    let branches: Vec<String> = partitions
        .iter()
        .map(|p| {
            let (oid, name) = values_of(p);
            let mut branch = format!("SELECT {columns}, {oid} AS {READ_OID}, {name} AS {READ_NAME} FROM {}", quote_ident(p));
            if let Some(condition) = condition {
                branch.push_str(&format!(" AS {alias} WHERE {}", of_table(condition, (READ_OID, READ_NAME), p)));
            }
            branch
        })
        .collect();
    format!("({})", branches.join(" UNION ALL "))
}

/// `text`, which writes the partition `partition`, with that one's
/// `tableoid`.
fn with_target(text: String, partition: &str) -> String {
    use super::table_oids::{TARGET_NAME, TARGET_OID, of_table};
    if text.contains(TARGET_OID) { of_table(&text, (TARGET_OID, TARGET_NAME), partition) } else { text }
}

/// Plans `stmt`, which may name a parent: [`rewrite_once`], and again on
/// what it wrote while that still reads a parent (the routed `INSERT` of
/// values that read one).
/// The statement's leading WITH items: name, where the body is, and
/// whether it may name itself (`RECURSIVE`).
fn with_items(stmt: &str) -> Vec<(String, std::ops::Range<usize>, bool)> {
    let Ok(Some((defs, _))) = crate::core::rql::cte::split_with(stmt) else { return Vec::new() };
    let mut at = 0;
    let mut out = Vec::new();
    for d in defs {
        let Some(found) = stmt.get(at..).and_then(|rest| rest.find(d.body.as_str())) else { return Vec::new() };
        let start = at + found;
        at = start + d.body.len();
        out.push((d.name.to_ascii_lowercase(), start..at, d.recursive));
    }
    out
}

/// Where the statement proper starts, after its leading WITH; 0 without one.
fn after_with(stmt: &str) -> usize {
    match crate::core::rql::cte::split_with(stmt) {
        Ok(Some((_, outer))) if stmt.ends_with(outer.as_str()) => stmt.len() - outer.len(),
        _ => 0,
    }
}

/// `WITH … INSERT INTO t … SELECT …` as `INSERT INTO t … WITH … SELECT …`,
/// which is the same statement with its items beside the query that reads
/// them. What else reads one is given them by [`with_in_queries`].
fn with_in_source(database: &Database, stmt: &str) -> Option<String> {
    let at = after_with(stmt);
    if at == 0 {
        return None;
    }
    let (with, insert) = stmt.split_at(at);
    let Some(query) = insert_query(insert) else { return with_in_queries(database, with.trim(), insert, 0) };
    let text = with_in_queries(database, with.trim(), insert, query.end)?;
    Some(format!("{}{} {}", &text[..query.start], with.trim(), &text[query.start..]))
}

/// What [`with_in_source`] became, with the items each value or `RETURNING`
/// query was given in front of the statement again, where one is run: read
/// where it stood, the item's own query was taken for a value, and `(WITH m
/// AS (SELECT 300 AS top) SELECT top FROM m)` became `WITH m AS 300 …`.
fn items_in_front(rewrite: Rewrite) -> Rewrite {
    let front = |text: String| crate::core::rql::cte::hoist_nested_with(&text).unwrap_or(text);
    match rewrite {
        Rewrite::Unchanged => Rewrite::Unchanged,
        Rewrite::Text(text) => Rewrite::Text(front(text)),
        Rewrite::Many { mut statements, verb, counted } => {
            for text in &mut statements.texts {
                *text = front(std::mem::take(text));
            }
            Rewrite::Many { statements, verb, counted }
        }
    }
}

/// `WITH m AS (…) INSERT INTO t VALUES (1, (SELECT v FROM m))` with the items
/// before each query of the `INSERT` from `from` on that reads one. `None`
/// where an item is read outside a query, or may give another answer to each
/// that reads it.
fn with_in_queries(database: &Database, with: &str, insert: &str, from: usize) -> Option<String> {
    let (defs, _) = crate::core::rql::cte::split_with(&format!("{with} SELECT 1")).ok()??;
    let queries = queries_within(insert);
    let mut readers: Vec<std::ops::Range<usize>> = Vec::new();
    for r in lock_set::relation_references(insert) {
        if r.is_written() || r.span.start < from || !defs.iter().any(|d| d.name.eq_ignore_ascii_case(&r.name)) {
            continue;
        }
        // The outermost, as they are in the order they open.
        let query = queries.iter().find(|q| q.contains(&r.span.start))?;
        if !readers.contains(query) {
            readers.push(query.clone());
        }
    }
    if !readers.is_empty() && defs.iter().any(|d| answers_anew(database, &d.body)) {
        return None;
    }
    readers.sort_unstable_by_key(|q| q.start);
    let mut text = insert.to_string();
    for query in readers.into_iter().rev() {
        let read = super::trigger_exec::with_before(&format!("{with} "), &insert[query.clone()]);
        text.replace_range(query, &read);
    }
    Some(text)
}

/// Whether a reference to `name` at `at` reads a WITH item rather than the
/// table: an item is seen after its body, and inside it only when recursive.
/// `WITH t AS (SELECT * FROM t)` reads the table `t`.
fn names_an_item(items: &[(String, std::ops::Range<usize>, bool)], name: &str, at: usize) -> bool {
    let name = name.to_ascii_lowercase();
    // Not an item of the leading WITH (a nested one's): as before, the item.
    if !items.iter().any(|(n, ..)| *n == name) {
        return true;
    }
    items.iter().any(|(n, body, recursive)| *n == name && (at >= body.end || (*recursive && body.contains(&at))))
}

/// `tx` is the statement's own transaction, begun here when a read's
/// snapshot has to be taken for it; `source` is left the snapshot a
/// statement that stores what it reads must read under.
pub(super) async fn rewrite(
    database: &Arc<Database>,
    state: &mut SessionState,
    stmt: &str,
    tx: &mut OwnedStatementTx<'_>,
    source: &mut Option<Visibility>,
) -> io::Result<Result<Rewrite, Failure>> {
    let mut text: Option<String> = crate::core::rql::outer_columns::only_of_a_parent(database, stmt);
    // Three, and the first may only give a search its partitions' lexicons.
    for pass in 0..4 {
        let planned = match rewrite_once(database, state, text.as_deref().unwrap_or(stmt), pass == 0, tx, source).await? {
            Ok(planned) => planned,
            Err(e) => return Ok(Err(e)),
        };
        match planned {
            Rewrite::Text(next) => text = Some(next),
            Rewrite::Unchanged => break,
            many => return Ok(updated_with_parents_defaults(database, state, stmt, many).await),
        }
    }
    let made = text.map_or(Rewrite::Unchanged, Rewrite::Text);
    Ok(updated_with_parents_defaults(database, state, stmt, made).await)
}

/// What a statement that reads a parent reads it as.
#[derive(Clone, Copy, PartialEq)]
enum Reads {
    /// A query: everything under the statement's one snapshot.
    Whole,
    /// `INSERT … SELECT`, `CREATE TABLE … AS`: what it stores.
    Source,
    /// Any other statement: under snapshots taken where it runs.
    Later,
}

fn reads_of(stmt: &str) -> Reads {
    use crate::core::rql::statement_snapshot;
    // (A write fed by a WITH query or a derived table reads as one too.)
    if statement_snapshot::in_write_scope() || statement_snapshot::is_read_only(stmt) {
        return if statement_snapshot::in_scope() { Reads::Whole } else { Reads::Later };
    }
    let starts = |text: &str, word: &str| crate::core::sql_scan::starts_with_keyword(text.trim_start(), word);
    let stores = starts(stmt, "INSERT")
        || starts(stmt, "CREATE")
        || matches!(crate::core::rql::cte::split_with(stmt), Ok(Some((_, outer))) if starts(&outer, "INSERT"));
    if stores { Reads::Source } else { Reads::Later }
}

/// How often a statement is planned again because partitions came or went
/// while it was.
const PLANS: usize = 6;

/// One pass of [`rewrite`].
///
/// A read sees all of what another statement wrote, or nothing: the rows of
/// a load that makes partitions as it goes are in partitions listed at one
/// moment and read at another otherwise, and the read had those of the
/// partitions there were. So, in this order: the parents are locked, the
/// partitions listed, and the relations the statement reads locked (waiting
/// for whoever drops one, or is making it); then the snapshot is taken, and
/// the list looked at again. What is new since is read too: a row the
/// snapshot sees is in a partition committed before it, so listed by then.
///
/// The `first` pass gives a search of a parent the lexicons of its
/// partitions, and leaves the rest to the next.
async fn rewrite_once(
    database: &Arc<Database>,
    state: &mut SessionState,
    stmt: &str,
    first: bool,
    tx: &mut OwnedStatementTx<'_>,
    source: &mut Option<Visibility>,
) -> io::Result<Result<Rewrite, Failure>> {
    use crate::core::rql::{executor::lock_statement_set, statement_snapshot};
    macro_rules! tri {
        ($e:expr) => {
            match $e {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            }
        };
    }
    let ctes = crate::core::rql::views::cte_names(stmt);
    let items = with_items(stmt);
    let refs: Vec<lock_set::RelationRef> = lock_set::relation_references(stmt)
        .into_iter()
        .filter(|r| !ctes.contains(&r.name.to_ascii_lowercase()) || !names_an_item(&items, &r.name, r.span.start))
        .filter(|r| database.declared_partitions.contains(&r.name))
        .collect();
    // `SHOW COLUMNS FROM parent` asks about the parent itself: its name stays
    // a name. Written out as its partitions it was "takes one table name".
    if refs.is_empty() || crate::core::sql_scan::starts_with_keyword(stmt.trim_start(), "SHOW") {
        return Ok(Ok(Rewrite::Unchanged));
    }
    let owner = crate::core::mvcc::owner::ensure();
    let named: Vec<(String, TableMode)> = refs.iter().map(|r| (r.name.clone(), r.mode)).collect();
    tri!(database.tables_for(&named, owner).await.map_err(engine));
    let reads = reads_of(stmt);
    let mut before: Option<Planned> = None;
    // Where the statement's snapshot is, once taken here.
    let mut snapshot_at: Option<usize> = None;
    // An earlier pass listed partitions for this snapshot: the lists made
    // here are later ones, and hold every partition it sees a row in.
    let given = source.is_some();
    for plans in 1.. {
        let mark = statement_snapshot::mark();
        let settled = dp::Settled::mark(database);
        let parents = tri!(parents_of(database, state, &refs).await);
        if before.is_none() {
            // A block's read of the catalogue took the statement's snapshot:
            // it is taken below, with the locks held.
            statement_snapshot::rewind(mark);
        }
        if parents.is_empty() {
            return Ok(Ok(Rewrite::Unchanged));
        }
        // A search of a parent asks its partitions' lexicons: a parent holds
        // no row, so no word. No snapshot is taken for the statement yet.
        if first && before.is_none() {
            let mut searching: Option<String> = None;
            for loaded in &parents {
                let partitions: Vec<&str> = loaded.parent.partitions.iter().map(|p| p.name.as_str()).collect();
                let text = searching.as_deref().unwrap_or(stmt);
                if let Some(next) = crate::core::search::sql::with_lexicons_of(database, text, &loaded.parent.name, &partitions) {
                    searching = Some(next);
                }
            }
            if let Some(text) = searching {
                return Ok(Ok(Rewrite::Text(text)));
            }
        }
        let Some(planned) = tri!(plan(database, state, stmt, &refs, &parents)) else {
            let target = refs.iter().find(|r| r.is_written()).expect("an INSERT has a target");
            let loaded = parents.iter().find(|l| l.parent.name.eq_ignore_ascii_case(&target.name)).expect("a target is loaded");
            if after_with(stmt) > 0 {
                let moved = with_in_source(database, stmt);
                let target = moved.as_deref().and_then(|text| {
                    lock_set::relation_references(text).into_iter().find(|r| r.is_written() && r.name == target.name)
                });
                let (Some(text), Some(target)) = (moved, target) else {
                    return Ok(Err(refuse("0A000", WRITES_FROM_INSIDE)));
                };
                return Ok(Box::pin(route_insert(database, state, &text, &target, loaded)).await?.map(items_in_front));
            }
            // Its source may read parents: those reads are rewritten when the
            // statements made here run.
            return Box::pin(route_insert(database, state, stmt, target, loaded)).await;
        };
        if let Some(before) = &before {
            if before.uses == planned.uses {
                return Ok(Ok(Box::pin(each_alone::chosen(database, state, planned)).await));
            }
            if plans >= PLANS {
                return Ok(Ok(Box::pin(each_alone::chosen(database, state, planned)).await));
            }
        }
        // Every relation it reads or writes, before the snapshot.
        let text = match &planned.rewrite {
            Rewrite::Text(text) => text.as_str(),
            _ => stmt,
        };
        tri!(lock_statement_set(database, text).await.map_err(engine));
        tri!(database.tables_for(&planned.uses, owner).await.map_err(engine));
        let gone: Vec<(String, TableMode)> = planned.uses.iter().filter(|(p, _)| !database.has_table(p)).cloned().collect();
        if !gone.is_empty() && plans < PLANS {
            // Dropped as this was planned. Its name's lock comes when the one
            // who dropped it is done, and the list is without it then.
            tri!(database.lock_names(&gone, owner).await.map_err(engine));
            // Kept, they were in the way of whoever makes the partition
            // again, this statement itself too.
            for (partition, mode) in gone.iter().filter(|(p, _)| !database.has_table(p)) {
                if let Some(o) = owner {
                    database.row_locks.table_locks().release_mode(o.owner, &database.lock_key(partition), *mode);
                }
            }
            if before.take().is_some() {
                statement_snapshot::rewind(snapshot_at.unwrap_or(mark));
            }
            continue;
        }
        let widened = before.as_ref().is_some_and(|b| b.uses.iter().all(|p| planned.uses.contains(p)));
        if widened {
            // The partitions made since the list the snapshot was taken by,
            // and all of that list.
            return Ok(Ok(Box::pin(each_alone::chosen(database, state, planned)).await));
        }
        if before.is_some() {
            statement_snapshot::rewind(snapshot_at.unwrap_or(mark));
        }
        if reads != Reads::Later {
            // A CTE's rows are written under the statement's transaction, so
            // its snapshot is that transaction's.
            let reader = match state.current_tx() {
                Some(tx) => tx,
                None if crate::core::rql::cte::has_with_clause(text) || statement_snapshot::in_write_scope() => tx.begin(),
                None => crate::core::mvcc::transaction::FROZEN_TX,
            };
            let take = || Visibility::for_snapshot(database.transactions.snapshot(reader), database.transactions.clone());
            snapshot_at = Some(statement_snapshot::mark());
            if reads == Reads::Whole {
                let _ = statement_snapshot::get_or_take_noting(&database.transactions, statement_snapshot::Noting::Derived, take);
            } else if !given {
                *source = Some(take());
            }
        }
        if settled.still(database) {
            return Ok(Ok(Box::pin(each_alone::chosen(database, state, planned)).await));
        }
        before = Some(planned);
    }
    unreachable!("the last plan is taken as it is")
}

/// The parents `refs` name, with their partitions.
async fn parents_of(database: &Arc<Database>, state: &SessionState, refs: &[lock_set::RelationRef]) -> Result<Vec<Loaded>, Failure> {
    let mut parents: Vec<Loaded> = Vec::new();
    for r in refs {
        if parents.iter().any(|l| l.parent.name.eq_ignore_ascii_case(&r.name)) {
            continue;
        }
        parents.extend(load(database, state, &r.name).await?);
    }
    Ok(parents)
}

const WRITES_FROM_INSIDE: &str = "this statement writes a partitioned table from inside another statement (a WITH query, MERGE): \
                                  write it with a plain INSERT, UPDATE or DELETE";

/// A statement written for the partitions `parents` have.
struct Planned {
    rewrite: Rewrite,
    /// The partitions it reads and writes, in name order.
    uses: Vec<(String, TableMode)>,
    /// The same read, a partition at a time, where it can be one
    /// (`each_alone::text`).
    alone: Option<(String, String)>,
}

/// `stmt` for the partitions `parents` have; `None` for an `INSERT` into
/// one, which is routed ([`route_insert`]).
fn plan(
    database: &Database,
    state: &SessionState,
    stmt: &str,
    refs: &[lock_set::RelationRef],
    parents: &[Loaded],
) -> Result<Option<Planned>, Failure> {
    let mut uses: Vec<(String, TableMode)> = Vec::new();
    let rewrite = plan_into(database, state, stmt, refs, parents, &mut uses)?;
    uses.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    uses.dedup();
    let alone = match (&rewrite, refs, parents) {
        (Some(Rewrite::Text(_)), [_], [loaded]) => each_alone::text(database, stmt, loaded),
        _ => None,
    };
    Ok(rewrite.map(|rewrite| Planned { rewrite, uses, alone }))
}

fn plan_into(
    database: &Database,
    state: &SessionState,
    stmt: &str,
    refs: &[lock_set::RelationRef],
    parents: &[Loaded],
    uses: &mut Vec<(String, TableMode)>,
) -> Result<Option<Rewrite>, Failure> {
    // A partition written below that is refused is told of by these names.
    if let Some(rights) = &state.rights {
        parents.iter().for_each(|l| rights.note_written_out(&l.parent.name));
    }
    // Planned here every time: never from a parse learned for the parent.
    crate::core::rql::prepared::note_rewritten();
    let of = |name: &str| parents.iter().find(|l| l.parent.name.eq_ignore_ascii_case(name));
    let first = stmt.trim_start().split(|c: char| c.is_whitespace() || c == '(').next().unwrap_or("").to_ascii_uppercase();
    // A write behind a leading WITH is that write, each partition's with the
    // same items before it.
    let items = with_items(stmt);
    let start = after_with(stmt);
    let written_as = stmt[start..].trim_start().split(|c: char| c.is_whitespace() || c == '(').next().unwrap_or("").to_ascii_uppercase();
    let verb: Option<&'static str> = match written_as.as_str() {
        "INSERT" => Some("INSERT"),
        "UPDATE" => Some("UPDATE"),
        "DELETE" => Some("DELETE"),
        _ => None,
    };
    let reads_only = matches!(first.as_str(), "SELECT" | "VALUES" | "TABLE");
    let written: Vec<&lock_set::RelationRef> =
        refs.iter().filter(|r| !reads_only && r.is_written() && of(&r.name).is_some()).collect();
    let target = match (written.as_slice(), verb) {
        ([], _) => None,
        ([one], Some(_)) if one.span.start >= start && !stmt[start..one.span.start].contains('(') => Some(*one),
        _ => return Err(refuse("0A000", WRITES_FROM_INSIDE)),
    };
    // An item that writes would write once for each partition.
    let item_writes = |body: &str| {
        ["INSERT", "UPDATE", "DELETE", "MERGE"].iter().any(|w| crate::core::sql_scan::starts_with_keyword(&body[after_with(body)..], w))
    };
    if target.is_some() && items.iter().any(|(_, body, _)| item_writes(stmt[body.clone()].trim_start())) {
        return Err(refuse("0A000", WRITES_FROM_INSIDE));
    }
    let single = lock_set::single_relation(stmt);
    // An `INSERT … SELECT`'s query, when it reads one relation: narrowed by
    // its own condition as a statement of its own is. Read through every
    // partition, a rollup of one hour copied the whole table to find it.
    let source: Option<(std::ops::Range<usize>, lock_set::SingleRelation)> = (verb == Some("INSERT"))
        .then(|| insert_query(stmt))
        .flatten()
        .and_then(|range| Some((range.clone(), lock_set::single_relation(stmt.get(range)?)?)));
    // And each derived table's or `WITH` query's own, the same way: the
    // statement `ORDER BY` an aggregate it does not select is written as, or
    // a `count(*)` over a grouped read.
    let derived: Vec<(std::ops::Range<usize>, lock_set::SingleRelation)> = if single.is_some() {
        Vec::new()
    } else {
        derived_queries(stmt)
            .into_iter()
            .filter_map(|range| Some((range.clone(), lock_set::single_relation(stmt.get(range)?)?)))
            .collect()
    };
    // Whether it asks which partition a row it reads is in.
    let asks_oids = stmt.contains(super::table_oids::READ_OID);
    let searched = crate::core::search::sql::named_companions(stmt, "");
    // Every read of a parent, as its partitions.
    let mut edits: Vec<(std::ops::Range<usize>, String)> = Vec::new();
    for r in refs {
        if target.is_some_and(|t| t.span == r.span) {
            continue;
        }
        let Some(loaded) = of(&r.name) else { continue };
        // The query the read is alone in, and where it is in the statement.
        let whole = single.as_ref().filter(|s| reads_only && refs.len() == 1 && s.name.eq_ignore_ascii_case(&r.name));
        let alone = match whole {
            Some(s) => Some((0..stmt.len(), s)),
            None => source
                .iter()
                .chain(derived.iter())
                .find(|(range, s)| {
                    s.name.eq_ignore_ascii_case(&r.name)
                        && range.contains(&r.span.start)
                        && refs.iter().filter(|other| range.contains(&other.span.start)).count() == 1
                })
                .map(|(range, s)| (range.clone(), s)),
        };
        let narrowed = alone.as_ref().map(|(_, s)| *s);
        let query = alone.as_ref().map_or(stmt, |(range, _)| &stmt[range.clone()]);
        let mut reachable = match narrowed {
            Some(s) => loaded.parent.reachable(&constraints(loaded, &s.conjuncts)),
            None => loaded.parent.partitions.iter().collect(),
        };
        let ordered_by = in_key_order(loaded, &mut reachable);
        uses.extend(reachable.iter().map(|p| (p.name.clone(), TableMode::AccessShare)));
        let own_alias = quote_ident(&r.name);
        if asks_oids {
            let mut read: Vec<&str> = reachable.iter().map(|p| p.name.as_str()).collect();
            let none = read.is_empty();
            if let Some(first) = loaded.parent.partitions.first().filter(|_| none) {
                // No partition can hold such a row: no row of one, which has
                // the columns.
                uses.push((first.name.clone(), TableMode::AccessShare));
                read.push(&first.name);
            } else if none {
                read.push(&loaded.parent.name);
            }
            let named = narrowed.and_then(|s| {
                super::partition_aggregates::named_columns(query, &loaded.fields, &s.name, &s.name_span, s.alias.as_deref())
            });
            let condition = narrowed.and_then(|s| query.get(s.condition.clone()?)).map(str::trim).filter(|c| !c.is_empty());
            let condition = if none { Some("FALSE") } else { condition };
            let alias = narrowed.and_then(|s| s.alias.clone()).unwrap_or_else(|| own_alias.clone());
            let union = union_with_oids(loaded, &read, &alias, condition, named.as_deref(), &searched);
            edits.push((r.span.clone(), if r.aliased { union } else { format!("{union} AS {own_alias}") }));
            continue;
        }
        let text = match reachable.as_slice() {
            // Nothing to read: the parent itself, which holds no row.
            [] => continue,
            // (One whose columns are in another order is read by their names.)
            [one] if attached::in_parents_order(database, loaded, &one.name) => {
                if r.aliased {
                    quote_ident(&one.name)
                } else {
                    format!("{} AS {own_alias}", quote_ident(&one.name))
                }
            }
            many => {
                // Aggregates of the parent alone: each partition's own,
                // combined (`partition_aggregates`).
                if let Some(s) = narrowed
                    && let Some(text) = super::partition_aggregates::per_partition(
                        query,
                        &super::partition_aggregates::Source {
                            fields: &loaded.fields,
                            parent: &loaded.parent.name,
                            partitions: many.iter().map(|p| quote_ident(&p.name)).collect(),
                            alias: s.alias.clone().unwrap_or_else(|| own_alias.clone()),
                            written_alias: s.alias.as_deref(),
                            condition: s.condition.clone(),
                            ordered_by,
                        },
                    )
                {
                    match &alone {
                        Some((range, _)) if range.len() < stmt.len() => {
                            // (Apart from what follows it: an `ON CONFLICT`.)
                            edits.push((range.clone(), text + " "));
                            continue;
                        }
                        _ => return Ok(Some(Rewrite::Text(text))),
                    }
                }
                let pushed = narrowed.and_then(|s| {
                    let condition = query.get(s.condition.clone()?)?.trim();
                    (!condition.is_empty()).then(|| (s.alias.clone().unwrap_or_else(|| own_alias.clone()), condition))
                });
                let named = narrowed.and_then(|s| {
                    super::partition_aggregates::named_columns(query, &loaded.fields, &s.name, &s.name_span, s.alias.as_deref())
                });
                let union = match &pushed {
                    Some((alias, condition)) => union_of(loaded, many, alias, Some(*condition), named.as_deref(), &searched),
                    None => union_of(loaded, many, &own_alias, None, named.as_deref(), &searched),
                };
                if r.aliased { union } else { format!("{union} AS {own_alias}") }
            }
        };
        edits.push((r.span.clone(), text));
    }
    let apply = |edits: &[(std::ops::Range<usize>, String)]| {
        let mut sorted: Vec<&(std::ops::Range<usize>, String)> = edits.iter().collect();
        sorted.sort_by_key(|(span, _)| std::cmp::Reverse(span.start));
        let mut text = stmt.to_string();
        for (span, with) in sorted {
            text.replace_range(span.clone(), with);
        }
        text
    };
    let Some(target) = target else {
        if edits.is_empty() {
            return Ok(Some(Rewrite::Unchanged));
        }
        return Ok(Some(Rewrite::Text(apply(&edits))));
    };
    let loaded = of(&target.name).expect("a written parent is loaded");
    let verb = verb.expect("a target has a verb");
    if read_only(state) {
        return Err(refuse("25006", read_only_message(verb)));
    }
    if verb == "INSERT" {
        return Ok(None);
    }
    let moves_key = verb == "UPDATE"
        && assigned_columns(&stmt[start..]).iter().any(|c| loaded.parent.keys.iter().any(|k| c.eq_ignore_ascii_case(k)));
    let reachable = match single.as_ref().filter(|s| s.name.eq_ignore_ascii_case(&target.name)) {
        Some(s) => loaded.parent.reachable(&constraints(loaded, &s.conjuncts)),
        None => loaded.parent.partitions.iter().collect(),
    };
    uses.extend(reachable.iter().map(|p| (p.name.clone(), TableMode::RowExclusive)));
    let keep_name = !target.aliased && qualifies_with(stmt, &target.name, &target.span);
    let mut statements: Vec<String> = reachable
        .iter()
        .map(|p| {
            let mut all = edits.clone();
            let by_name = match attached::in_parents_order(database, loaded, &p.name) {
                true => Vec::new(),
                false => attached::returned_by_name(stmt, start, target, loaded)?,
            };
            // (They may say whose the columns are, where the client did not.)
            let own = format!("{}.", quote_ident(&target.name));
            let name = if keep_name || !target.aliased && by_name.iter().any(|(_, text)| text.starts_with(&own)) {
                format!("{} AS {}", quote_ident(&p.name), quote_ident(&target.name))
            } else {
                quote_ident(&p.name)
            };
            all.push((target.span.clone(), name));
            all.extend(by_name);
            Ok(with_target(apply(&all), &p.name))
        })
        .collect::<Result<_, Failure>>()?;
    // (Each partition's statement works the items out again, over the same
    // rows: the same answer. One that asks for another each time is worked
    // out once before them, `work_out_once`.)
    // An `UPDATE` of the key: a row it leaves outside its partition's
    // bound moves, as PostgreSQL moves it. After every partition's update,
    // each partition's strays go through the parent (routed as an INSERT
    // is, 23514 where none takes them) and are deleted where they were,
    // in the one block. A partition's own rows meet its condition, so a
    // row moved in is never moved again.
    if moves_key && !statements.is_empty() {
        // A row that moves is returned before it does.
        let returned = crate::core::rql::join::find_keyword(stmt, "RETURNING", start);
        if returned.is_some_and(|at| stmt[at..].contains(super::table_oids::TARGET_OID)) {
            return Err(refuse(
                "0A000",
                format!(
                    "tableoid cannot be returned by an UPDATE that may move rows of the partitioned table \"{}\" to \
                     another partition: read it with a SELECT afterwards",
                    loaded.parent.name
                ),
            ));
        }
        let counted = statements.len();
        let columns = loaded.fields.iter().map(|f| quote_ident(&f.name)).collect::<Vec<_>>().join(", ");
        for p in &reachable {
            let own = loaded.condition(p);
            let stray = format!("NOT COALESCE({own}, FALSE)");
            statements.push(format!(
                "INSERT INTO {} ({columns}) SELECT {columns} FROM {} WHERE {stray}",
                quote_ident(&loaded.parent.name),
                quote_ident(&p.name)
            ));
            statements.push(format!("DELETE FROM {} WHERE {stray}", quote_ident(&p.name)));
        }
        return Ok(Some(Rewrite::Many { statements: statements.into(), verb, counted }));
    }
    Ok(Some(match statements.len() {
        // No partition can hold such a row: the parent, which holds none,
        // answers with its count of zero and its RETURNING's columns.
        0 if edits.is_empty() && !stmt.contains(super::table_oids::TARGET_OID) => Rewrite::Unchanged,
        0 => Rewrite::Text(with_target(apply(&edits), &loaded.parent.name)),
        1 => Rewrite::Text(statements.remove(0)),
        _ => {
            let counted = statements.len();
            Rewrite::Many { statements: statements.into(), verb, counted }
        }
    }))
}

/// Puts range partitions of one key column in that key's order, and names
/// it: every key in one is then below every key in the next. `None`, and
/// nothing moved, for any other (a `DEFAULT` holds keys from anywhere).
fn in_key_order<'a>(loaded: &'a Loaded, partitions: &mut [&Partition]) -> Option<&'a str> {
    let ([key], [kind]) = (loaded.parent.keys.as_slice(), loaded.kinds.as_slice()) else { return None };
    if !kind.ordered() || loaded.generated_key(key) || !partitions.iter().all(|p| matches!(p.bound, Bound::Range { .. })) {
        return None;
    }
    partitions.sort_by(|a, b| match (&a.bound, &b.bound) {
        (Bound::Range { from: x, .. }, Bound::Range { from: y, .. }) => dp::edge_vs_edge(x, y),
        _ => std::cmp::Ordering::Equal,
    });
    Some(key)
}

/// The bytes of the query an `INSERT … SELECT` reads its rows from: from its
/// `SELECT` to `ON CONFLICT`, `RETURNING` or the end. `None` for any other
/// `INSERT` (`VALUES`, a `WITH` query, a parenthesised one).
pub(super) fn insert_query(stmt: &str) -> Option<std::ops::Range<usize>> {
    let (toks, spans) = lock_set::tokens_spanned(stmt);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    if !kw(0, "INSERT") {
        return None;
    }
    let mut depth = 0usize;
    let mut select = None;
    let mut end = stmt.len();
    for i in 0..toks.len() {
        match toks[i] {
            Tok::Punct('(') => depth += 1,
            Tok::Punct(')') => depth = depth.saturating_sub(1),
            Tok::Punct(';') if depth == 0 => {
                end = spans[i].start;
                break;
            }
            _ if depth != 0 => {}
            _ if select.is_none() => {
                if kw(i, "WITH") || kw(i, "VALUES") || kw(i, "DEFAULT") {
                    return None;
                }
                if kw(i, "SELECT") {
                    select = Some(spans[i].start);
                }
            }
            _ if kw(i, "RETURNING") || (kw(i, "ON") && kw(i + 1, "CONFLICT")) => {
                end = spans[i].start;
                break;
            }
            _ => {}
        }
    }
    Some(select?..end)
}

/// The bytes inside the parentheses of each derived table (`FROM (SELECT …)`,
/// `JOIN (SELECT …)`) and `WITH` query (`name AS (SELECT …)`) of `stmt` that
/// is in nothing but others of them. Such a query names no column from
/// outside itself, so it can be written anew alone. One under `LATERAL`, in a
/// call (`extract(epoch FROM (SELECT …))`) or in an expression can.
fn derived_queries(stmt: &str) -> Vec<std::ops::Range<usize>> {
    let (toks, spans) = lock_set::tokens_spanned(stmt);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    let mut out = Vec::new();
    // Whether each open parenthesis, and all around it, is one of these; and
    // where the query inside starts.
    let mut open: Vec<(bool, usize)> = Vec::new();
    for i in 0..toks.len() {
        match toks[i] {
            Tok::Punct('(') => {
                let introduced = i > 0
                    && (kw(i - 1, "JOIN")
                        || (kw(i - 1, "FROM") && !(i > 1 && kw(i - 2, "DISTINCT")))
                        || kw(i - 1, "AS")
                        || kw(i - 1, "MATERIALIZED"));
                let within = open.last().is_none_or(|(ours, _)| *ours);
                open.push((introduced && within && kw(i + 1, "SELECT"), spans[i].end));
            }
            Tok::Punct(')') => {
                if let Some((true, start)) = open.pop() {
                    out.push(start..spans[i].start);
                }
            }
            _ => {}
        }
    }
    out
}

/// An `INSERT`'s parts, by where they are in its text.
struct InsertShape {
    /// The bytes of the column list's parentheses, and its names.
    columns: Option<(std::ops::Range<usize>, Vec<String>)>,
    /// Where a column list would go when there is none.
    list_at: usize,
    source: InsertSource,
    /// Where `ON CONFLICT` or `RETURNING` begins, or the text's end.
    tail: usize,
}

enum InsertSource {
    /// `VALUES (…), (…)`: the bytes inside each tuple's parentheses, and
    /// where the first `(` is.
    Values { tuples: Vec<std::ops::Range<usize>>, first: usize },
    /// `DEFAULT VALUES`, from here.
    Defaults { at: usize },
    /// A query, in these bytes.
    Query(std::ops::Range<usize>),
}

fn insert_shape(stmt: &str, target: &lock_set::RelationRef) -> Option<InsertShape> {
    let (toks, spans) = lock_set::tokens_spanned(stmt);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    // Past the target's own tokens.
    let mut at = spans.iter().position(|s| s.start >= target.span.end)?;
    if kw(at, "AS") {
        at += 2;
    }
    let mut columns = None;
    let opens_query = |i: usize| kw(i + 1, "SELECT") || kw(i + 1, "WITH") || kw(i + 1, "VALUES") || toks.get(i + 1) == Some(&Tok::Punct('('));
    if toks.get(at) == Some(&Tok::Punct('(')) && !opens_query(at) {
        let close = lock_set::past_parens(&toks, at);
        let names = toks[at..close.min(toks.len())]
            .iter()
            .filter_map(|t| match t {
                Tok::Word { text, quoted } => Some(if *quoted { lock_set::word_text(text, true) } else { text.to_ascii_lowercase() }),
                _ => None,
            })
            .collect();
        columns = Some((spans[at].start..spans.get(close - 1)?.end, names));
        at = close;
    }
    let list_at = spans.get(at)?.start;
    if kw(at, "OVERRIDING") {
        at += 3;
    }
    let end = stmt.trim_end().trim_end_matches(';').len();
    let tail_from = |from: usize| {
        (from..toks.len())
            .find(|&i| lock_set::depth_at(&toks, i) == 0 && (kw(i, "RETURNING") || (kw(i, "ON") && kw(i + 1, "CONFLICT"))))
            .map_or(end, |i| spans[i].start)
    };
    if kw(at, "DEFAULT") && kw(at + 1, "VALUES") {
        return Some(InsertShape { columns, list_at, source: InsertSource::Defaults { at: spans[at].start }, tail: tail_from(at + 2) });
    }
    if kw(at, "VALUES") {
        let mut tuples = Vec::new();
        let mut i = at + 1;
        let first = spans.get(i)?.start;
        loop {
            if toks.get(i) != Some(&Tok::Punct('(')) {
                return None;
            }
            let close = lock_set::past_parens(&toks, i);
            tuples.push(spans[i].end..spans.get(close - 1)?.start);
            i = close;
            if toks.get(i) == Some(&Tok::Punct(',')) {
                i += 1;
            } else {
                break;
            }
        }
        let tail = spans.get(i).map_or(end, |s| s.start.min(end));
        return Some(InsertShape { columns, list_at, source: InsertSource::Values { tuples, first }, tail });
    }
    let tail = tail_from(at);
    Some(InsertShape { columns, list_at, source: InsertSource::Query(spans.get(at)?.start..tail), tail })
}

fn no_partition(loaded: &Loaded, values: &[Option<String>]) -> Failure {
    let parent = &loaded.parent;
    // A number is told as it prints, not as the client wrote it: `'nan'`.
    let printed = |kind: Kind, v: &str| match kind {
        Kind::Double => crate::core::value_codec::parse_float8(v).map(crate::core::value_codec::pg_float8_text),
        Kind::Int => v.trim().parse::<i128>().ok().map(|n| n.to_string()),
        _ => None,
    };
    let shown = |(value, kind): (&Option<String>, &Kind)| {
        value.as_ref().map_or("null".to_string(), |v| format!("'{}'", printed(*kind, v).as_deref().unwrap_or(v)))
    };
    let detail = match (parent.keys.as_slice(), values) {
        ([key], [value]) => format!("partition key \"{key}\" is {}", shown((value, &loaded.kinds[0]))),
        _ => format!(
            "partition key ({}) is ({})",
            parent.keys.iter().map(|k| format!("\"{k}\"")).collect::<Vec<_>>().join(", "),
            values.iter().zip(&loaded.kinds).map(shown).collect::<Vec<_>>().join(", ")
        ),
    };
    refuse("23514", format!("no partition of relation \"{}\" found for row ({detail})", parent.name))
}

/// Where the rows of a partitioned table go, for a load that writes them
/// without statements (`copy::bulk`).
pub(super) struct Routes {
    loaded: Loaded,
}

impl Routes {
    pub(super) async fn load(database: &Arc<Database>, state: &SessionState, table: &str) -> Option<Routes> {
        lock_parent(database, table, TableMode::RowExclusive).await.ok()?;
        load(database, state, table).await.ok().flatten().map(|loaded| Routes { loaded })
    }

    pub(super) fn key_columns(&self) -> &[String] {
        &self.loaded.parent.keys
    }

    /// The value of the key column at `column` a field's text is; `None` when
    /// only the engine can read it.
    pub(super) fn scalar(&self, column: usize, text: &str) -> Option<Scalar> {
        if may_round(self.loaded.casts[column], text) {
            return None;
        }
        compared_instant_or_plain(self.loaded.kinds[column], text)
    }

    /// The place of the partition a row with this key goes to; `guess` is
    /// looked at first.
    pub(super) fn of(&self, key: &[Option<Scalar>], guess: Option<usize>) -> Option<usize> {
        let partitions = &self.loaded.parent.partitions;
        if let Some(at) = guess
            && partitions.get(at).is_some_and(|p| self.loaded.parent.takes(p, key))
        {
            return Some(at);
        }
        let found = self.loaded.parent.route(key)?;
        partitions.iter().position(|p| p.name == found.name)
    }

    pub(super) fn name(&self, at: usize) -> &str {
        &self.loaded.parent.partitions[at].name
    }

    /// The place of the partition `name`.
    pub(super) fn place(&self, name: &str) -> Option<usize> {
        self.loaded.parent.partitions.iter().position(|p| p.name.eq_ignore_ascii_case(name))
    }

    /// The refusal of a row whose key no partition takes.
    pub(super) fn no_partition(&self, key: &[Option<String>]) -> Failure {
        no_partition(&self.loaded, key)
    }

    /// Whether a row with no partition gets one made.
    pub(super) fn grows(&self) -> bool {
        self.loaded.parent.analytics.is_some()
    }

    /// Makes the partitions these keys need; `false` when that failed, for
    /// the statement path to meet and report.
    pub(super) async fn grow(&mut self, database: &Arc<Database>, state: &mut SessionState, keys: &[Vec<Option<Scalar>>]) -> io::Result<bool> {
        Ok(analytics::make_missing(database, state, &mut self.loaded, keys).await?.is_ok())
    }
}

/// A key column's value in a row's own text: an instant with no zone is the
/// session's wall clock.
fn compared_instant_or_plain(kind: Kind, text: &str) -> Option<Scalar> {
    match kind {
        Kind::TimestampTz | Kind::Timestamp | Kind::Date => compared_instant(kind, kind, text),
        _ => read_plain(kind, text),
    }
}

/// The columns whose default in `partition` is another than the parent's,
/// each with the parent's as an expression: a statement on the parent takes
/// those. (An identity column's is the parent's in every partition.)
async fn parents_defaults(
    database: &Arc<Database>,
    state: &SessionState,
    loaded: &Loaded,
    partition: &str,
) -> Result<Vec<(String, String)>, Failure> {
    let ours = &loaded.schema.defaults;
    let mut found = Vec::new();
    {
        let Some(view) = database.schema_view(partition) else { return Ok(Vec::new()) };
        let theirs = &view.schema().defaults;
        if ours == theirs {
            return Ok(Vec::new());
        }
        for column in loaded.fields.iter().filter(|f| !loaded.generated_key(&f.name)) {
            let of = |d: &&crate::core::rql::column_default::ColumnDefault| !d.is_deleted && d.column.eq_ignore_ascii_case(&column.name);
            let (our, their) = (ours.iter().find(of), theirs.iter().find(of));
            let identity = [our, their].into_iter().flatten().any(|d| d.identity.is_some());
            if !identity && our.map(|d| &d.expression) != their.map(|d| &d.expression) {
                found.push((column.name.clone(), our.cloned()));
            }
        }
    }
    let tx = state.current_tx().unwrap_or(crate::core::mvcc::transaction::FROZEN_TX);
    let mut out = Vec::with_capacity(found.len());
    for (column, default) in found {
        let Some(d) = default else {
            out.push((column, "NULL".to_string()));
            continue;
        };
        // A default that reads a table reads it as the role that writes.
        if crate::core::rql::table_defaults::reads(database.id, &d) {
            crate::core::rql::table_defaults::allowed(database, &d, tx).await.map_err(engine)?;
        }
        let expression = d.current(database.id).map(|e| e.into_owned()).unwrap_or_else(|_| d.expression.clone());
        out.push((column, expression));
    }
    Ok(out)
}

/// The `DEFAULT`s the `SET` of an `UPDATE` or an `ON CONFLICT` in `text`
/// assigns: each one's column, and where the word is.
fn defaults_set(text: &str) -> Vec<(String, std::ops::Range<usize>)> {
    if !crate::core::sql_scan::contains_ignore_ascii_case(text, b"default") {
        return Vec::new();
    }
    let (toks, spans) = lock_set::tokens_spanned(text);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    let name = |i: usize| match toks.get(i) {
        Some(Tok::Word { text, quoted }) => Some(lock_set::word_text(text, *quoted)),
        _ => None,
    };
    let Some(set) = (0..toks.len()).find(|&i| kw(i, "SET") && lock_set::depth_at(&toks, i) == 0) else {
        return Vec::new();
    };
    // Where the item that starts at `from` ends: at a comma, a word that
    // ends the list, or a bracket that closes what it is in.
    let end_of = |from: usize| {
        let mut i = from;
        while i < toks.len() {
            match &toks[i] {
                Tok::Punct('(') => i = lock_set::past_parens(&toks, i),
                Tok::Punct(',' | ')') => break,
                _ if ["WHERE", "FROM", "RETURNING"].iter().any(|w| kw(i, w)) => break,
                _ => i += 1,
            }
        }
        i
    };
    let mut out = Vec::new();
    let mut at = set + 1;
    while at < toks.len() {
        let end = end_of(at);
        let Some(equals) = (at..end).find(|&i| toks[i] == Tok::Punct('=') && lock_set::depth_at(&toks[at..], i - at) == 0) else {
            break;
        };
        if toks[at] == Tok::Punct('(') {
            // `(a, b) = (1, DEFAULT)`, or `= ROW (…)`.
            let names: Vec<String> = (at..equals).filter_map(name).collect();
            let mut value = if kw(equals + 1, "ROW") { equals + 3 } else { equals + 2 };
            for column in names {
                let past = end_of(value);
                if past == value + 1 && kw(value, "DEFAULT") {
                    out.push((column, spans[value].clone()));
                }
                value = past + 1;
            }
        } else if end == equals + 2 && kw(equals + 1, "DEFAULT") {
            // `column`, or `alias.column`.
            let column = if toks.get(at + 1) == Some(&Tok::Punct('.')) { name(at + 2) } else { name(at) };
            out.extend(column.map(|column| (column, spans[equals + 1].clone())));
        }
        if toks.get(end) != Some(&Tok::Punct(',')) {
            break;
        }
        at = end + 1;
    }
    out
}

/// `text` with the defaults its `SET` assigns as the parent has them, where
/// the partition's `differ` ([`parents_defaults`]).
fn setting_parents_defaults(text: String, differ: &[(String, String)]) -> String {
    if differ.is_empty() {
        return text;
    }
    let mut out = text.clone();
    for (column, span) in defaults_set(&text).into_iter().rev() {
        if let Some((_, expression)) = differ.iter().find(|(c, _)| c.eq_ignore_ascii_case(&column)) {
            out.replace_range(span, expression);
        }
    }
    out
}

/// The statements an `UPDATE` of a parent became, each with the parent's
/// defaults where it sets one.
async fn updated_with_parents_defaults(
    database: &Arc<Database>,
    state: &SessionState,
    stmt: &str,
    mut made: Rewrite,
) -> Result<Rewrite, Failure> {
    let update = &stmt[after_with(stmt)..];
    if matches!(made, Rewrite::Unchanged)
        || !crate::core::sql_scan::starts_with_keyword(update.trim_start(), "UPDATE")
        || defaults_set(update).is_empty()
    {
        return Ok(made);
    }
    let target = |text: &str| lock_set::relation_references(text).into_iter().find(|r| r.is_written()).map(|r| r.name);
    let Some(parent) = target(stmt).filter(|name| database.declared_partitions.contains(name)) else { return Ok(made) };
    let Some(loaded) = load(database, state, &parent).await? else { return Ok(made) };
    let texts: &mut [String] = match &mut made {
        Rewrite::Unchanged => &mut [],
        Rewrite::Text(text) => std::slice::from_mut(text),
        Rewrite::Many { statements, counted, .. } => &mut statements.texts[..*counted],
    };
    for text in texts {
        let Some(partition) = target(text).filter(|name| !name.eq_ignore_ascii_case(&parent)) else { continue };
        let differ = parents_defaults(database, state, &loaded, &partition).await?;
        let from = after_with(text);
        let update = setting_parents_defaults(text[from..].to_string(), &differ);
        text.replace_range(from.., &update);
    }
    Ok(made)
}

/// The next `count` values of the sequence `name`, in their order.
async fn numbers_of(database: &Arc<Database>, state: &mut SessionState, name: &str, count: usize) -> io::Result<Result<Vec<String>, Failure>> {
    let sql = format!("SELECT nextval({}) FROM generate_series(1, {count})", crate::auth::quote(&quote_ident(name)));
    Ok(match query(database, state, &sql).await? {
        Ok(rows) => {
            let found: Vec<String> = rows.rows.into_iter().filter_map(|row| row.into_iter().next().flatten()).collect();
            match found.len() == count {
                true => Ok(found),
                false => Err(engine(format!("the sequence \"{name}\" gave {} values of {count}", found.len()))),
            }
        }
        Err(e) => Err(engine(e)),
    })
}

/// The tuples of an `INSERT` for one partition that no statement has yet.
struct Group {
    name: String,
    /// Their text, how many they are, and which rows.
    tuples: String,
    count: usize,
    numbers: Vec<u32>,
    /// The parent's defaults this partition's differ from: of the columns
    /// the tuples leave out, and by its place in them of each other.
    left_out: Vec<(String, String)>,
    given: Vec<(usize, String)>,
    /// What follows them, `ON CONFLICT` and `RETURNING`.
    tail: String,
}

async fn route_insert(
    database: &Arc<Database>,
    state: &mut SessionState,
    stmt: &str,
    target: &lock_set::RelationRef,
    loaded: &Loaded,
) -> io::Result<Result<Rewrite, Failure>> {
    // A function its values call reads the rows written before: each is worked
    // out, and written, by a statement of its own.
    let goes = std::mem::take(&mut state.as_it_goes);
    let later = state.later_calls.take();
    let parent = &loaded.parent;
    let Some(shape) = insert_shape(stmt, target) else {
        return Ok(Err(refuse("0A000", format!("this form of INSERT into the partitioned table \"{}\" is not supported", parent.name))));
    };
    let of_values = goes.values || later.as_ref().is_some_and(|later| !later.values.is_empty());
    // So is one its RETURNING calls, but beside a query in `VALUES`, which
    // reads as of the statement's start.
    let returns_each = goes.returning || later.as_ref().is_some_and(|later| later.returning.is_some() || later.of_conflicts());
    let in_turn = of_values
        || returns_each
            && (matches!(shape.source, InsertSource::Query(_))
                || !crate::core::sql_scan::contains_ignore_ascii_case(&stmt[..shape.tail], b"select"));
    // Each key column's default.
    let default_of = |key: &String| loaded.schema.defaults.iter().find(|d| !d.is_deleted && d.column.eq_ignore_ascii_case(key));
    let defaults: Vec<Option<String>> = parent
        .keys
        .iter()
        .map(|key| {
            let d = default_of(key)?;
            // Its functions as they are now; where they cannot be called, the
            // expression as declared, which fails with its reason.
            Some(d.current(database.id).map(|e| e.into_owned()).unwrap_or_else(|_| d.expression.clone()))
        })
        .collect();
    let all_columns: Vec<String> = loaded.fields.iter().map(|f| f.name.clone()).collect();
    let named: Vec<String> = shape.columns.as_ref().map_or_else(|| all_columns.clone(), |(_, names)| names.clone());
    // Each key column's place among the named columns.
    let key_at: Vec<Option<usize>> = parent.keys.iter().map(|key| named.iter().position(|c| c.eq_ignore_ascii_case(key))).collect();

    // The rows of a query, as they came: each is a tuple's text once its
    // partition is known, and they are taken apart some at a time.
    let mut wire: Vec<u8> = Vec::new();
    let mut wire_at = 0;
    let mut types: Vec<u32> = Vec::new();
    // Each row as its tuple's pieces, the key among them or to be added.
    let mut rows: Vec<Vec<String>> = Vec::new();
    // What the tuples have of the named columns when there is no list.
    let mut width = named.len();
    match &shape.source {
        InsertSource::Values { tuples, .. } => {
            for span in tuples {
                let pieces: Vec<String> =
                    crate::core::sql_scan::split_top_level(&stmt[span.clone()], b',').into_iter().map(|p| p.trim().to_string()).collect();
                if shape.columns.is_none() {
                    width = width.min(pieces.len());
                }
                rows.push(pieces);
            }
            for ((tuple, at), value) in later.iter().flat_map(|later| &later.values) {
                match rows.get_mut(*tuple).and_then(|row| row.get_mut(*at)) {
                    Some(piece) => piece.clone_from(value),
                    None => return Ok(Err(engine("a value taken out of an INSERT was not put back".to_string()))),
                }
            }
        }
        InsertSource::Defaults { .. } => {
            width = 0;
            rows.push(Vec::new());
        }
        InsertSource::Query(span) => {
            // The client's query: its rows are held to its role here, since
            // the statements made below carry values only. Its privileges
            // were asked before its views were put in: asked again, those
            // of the tables under a view were the role's to hold.
            let was = std::mem::replace(&mut state.partition_internal, true);
            let mut with_calls = None;
            let taken = later.as_ref().filter(|later| !later.values.is_empty());
            if of_values {
                let piece = |at: usize, value: &Option<String>, oid: u32| {
                    let cast = named.get(at).and_then(|column| field(&loaded.fields, column)).and_then(cast_of);
                    routed_literal(value, oid, cast)
                };
                let query = &stmt[span.clone()];
                let read = Box::pin(super::trigger_exec::rows_with_calls(database, state, "", query, taken, goes.values, true, &piece)).await;
                with_calls = match read {
                    Ok(Ok(rows)) => rows,
                    Ok(Err(e)) => {
                        state.partition_internal = was;
                        return Ok(Err(e));
                    }
                    Err(e) => return Err(e),
                };
            }
            if let Some(found) = with_calls {
                state.partition_internal = was;
                let given = found.first().map_or(0, Vec::len);
                if given > named.len() {
                    return Ok(Err(refuse("42601", "INSERT has more expressions than target columns")));
                }
                if shape.columns.is_none() && given > 0 {
                    width = given;
                }
                rows = found;
            } else {
                let query = &stmt[span.clone()];
                let whole = match taken {
                    Some(later) => match later.put_back(query) {
                        Some(whole) => std::borrow::Cow::Owned(whole),
                        None => {
                            state.partition_internal = was;
                            return Ok(Err(engine("a value taken out of an INSERT was not put back".to_string())));
                        }
                    },
                    None => std::borrow::Cow::Borrowed(query),
                };
                let ran = wire_resolved_as_caller(database, state, &whole, &[]).await;
                state.partition_internal = was;
                let found = match ran? {
                    Ok(found) => found,
                    Err(e) => return Ok(Err(engine(e))),
                };
                wire_at = each_message(&found).take_while(|(kind, _)| *kind != b'D').map(|(_, message)| message.len()).sum();
                let described = decode(&found[..wire_at]);
                types = described.types;
                let given = described.names.len();
                if given > named.len() {
                    return Ok(Err(refuse("42601", "INSERT has more expressions than target columns")));
                }
                if shape.columns.is_none() {
                    width = given;
                }
                wire = found;
            }
        }
    }
    let from_query = matches!(shape.source, InsertSource::Query(_));
    let tuple_of = |message: &[u8]| -> Vec<String> {
        super::copy::data_row_fields(message)
            .into_iter()
            .zip(&named)
            .enumerate()
            .map(|(at, (value, column))| {
                let value = value.map(|v| String::from_utf8_lossy(v).into_owned());
                let cast = field(&loaded.fields, column).and_then(cast_of);
                routed_literal(&value, types.get(at).copied().unwrap_or(0), cast)
            })
            .collect()
    };
    // Each key column's place in a tuple, when the tuples carry it.
    let carried: Vec<Option<usize>> = key_at.iter().map(|at| at.filter(|at| *at < width)).collect();
    // The key columns the tuples leave out whose one default was computed:
    // appended to every row, in this order, and to the column list.
    let mut appended: Vec<usize> = Vec::new();
    // The columns a sequence numbers, when the rows go to several partitions:
    // in the order of the rows, and not partition by partition. Each with its
    // sequence and its place in the tuples; those with none go behind the
    // key columns. Known once the first rows are.
    let mut sequenced: Vec<(String, String, Option<usize>)> = Vec::new();
    let mut overrides = false;
    let mut first_rows = true;
    // An analytics table's partitions with those these rows need and it did
    // not have.
    let mut grown: Option<Loaded> = None;
    // The text around the tuples, for a partition's name.
    let tail = &stmt[shape.tail..];
    let keep_name = !target.aliased && qualifies_with(stmt, &target.name, &target.span);
    let source_at = match &shape.source {
        InsertSource::Values { first, .. } => *first,
        InsertSource::Defaults { at } => *at,
        InsertSource::Query(span) => span.start,
    };
    let overriding = crate::core::sql_scan::contains_ignore_ascii_case(
        &stmt[shape.columns.as_ref().map_or(shape.list_at, |(span, _)| span.end)..source_at],
        b"overriding",
    );
    // (`more`: the columns put behind the tuples; `overrides`: an identity
    // column's numbers are among them.)
    let head = |partition: &str, more: &[String], overrides: bool| {
        let system = if overrides { " OVERRIDING SYSTEM VALUE " } else { "" };
        let mut text = stmt[..target.span.start].to_string();
        text.push_str(&quote_ident(partition));
        if keep_name {
            text.push_str(&format!(" AS {}", quote_ident(&target.name)));
        }
        let listed = |names: &[String]| names.iter().map(|n| quote_ident(n)).collect::<Vec<_>>().join(", ");
        let rebuilt = from_query || matches!(shape.source, InsertSource::Defaults { .. });
        match &shape.columns {
            Some((span, names)) => {
                text.push_str(&stmt[target.span.end..span.end - 1]);
                for column in more {
                    text.push_str(&format!(", {}", quote_ident(column)));
                }
                let _ = names;
                text.push(')');
                text.push_str(system);
                text.push_str(&stmt[span.end..source_at]);
                if rebuilt {
                    text.push_str(" VALUES ");
                }
            }
            None => {
                text.push_str(&stmt[target.span.end..shape.list_at]);
                if !more.is_empty() || rebuilt || overrides || !attached::in_parents_order(database, loaded, partition) {
                    let mut names: Vec<String> = all_columns.iter().take(width).cloned().collect();
                    names.extend(more.iter().cloned());
                    if names.is_empty() {
                        // `DEFAULT VALUES` with nothing computed.
                        text.push_str(&stmt[shape.list_at..source_at]);
                        text.push_str("DEFAULT VALUES");
                        return text;
                    }
                    text.push_str(&format!(" ({}) {system}", listed(&names)));
                }
                text.push_str(&stmt[shape.list_at..source_at]);
                if rebuilt {
                    text.push_str(" VALUES ");
                }
            }
        }
        text
    };
    let returning = crate::core::rql::lexer_ir::returning_split(stmt).is_some();
    let mut statements = Statements { tables: vec![loaded.parent.name.clone()], ..Default::default() };
    let mut text_bytes = 0u64;
    let mut groups: Vec<Group> = Vec::new();
    let mut number = 0u32;
    let most = ROWS_PER_INSERT.min(crate::core::rql::row_pieces::piece_rows());
    loop {
        if from_query {
            let mut taken = 0;
            for (kind, message) in each_message(&wire[wire_at..]) {
                if rows.len() >= crate::core::rql::row_pieces::piece_rows() || taken > ROUTED_BYTES {
                    break;
                }
                taken += message.len();
                if kind != b'D' {
                    continue;
                }
                rows.push(tuple_of(message));
            }
            wire_at = if taken == 0 { wire.len() } else { wire_at + taken };
        }
        let (keys, texts) = match key_values(database, state, loaded, &defaults, &carried, &mut rows, &mut appended).await? {
            Ok(found) => found,
            Err(e) => return Ok(Err(e)),
        };
        let known = &grown.as_ref().unwrap_or(loaded).parent;
        if known.analytics.is_some() && keys.iter().any(|k| known.route(k).is_none()) {
            let mut more = grown.take().unwrap_or_else(|| loaded.clone());
            if let Err(e) = analytics::make_missing(database, state, &mut more, &keys).await? {
                return Ok(Err(e));
            }
            grown = Some(more);
        }
        let parent = &grown.as_ref().unwrap_or(loaded).parent;
        if std::mem::take(&mut first_rows) {
            let one = keys.first().and_then(|k| parent.route(k)).map(|p| p.name.as_str());
            let several = from_query && wire_at < wire.len()
                || keys.iter().skip(1).any(|k| parent.route(k).map(|p| p.name.as_str()) != one);
            for d in loaded.schema.defaults.iter().filter(|d| several && !d.is_deleted) {
                let always = d.identity == Some(crate::core::rql::column_default::IdentityKind::Always);
                let place = named[..width].iter().position(|c| c.eq_ignore_ascii_case(&d.column));
                let left = |row: &Vec<String>| place.is_none_or(|at| row.get(at).is_some_and(|e| e.eq_ignore_ascii_case("DEFAULT")));
                if (d.identity.is_some() && overriding)
                    || parent.keys.iter().any(|k| k.eq_ignore_ascii_case(&d.column))
                    || (place.is_some() && from_query)
                    || !rows.iter().all(left)
                {
                    continue;
                }
                if let Some(sequence) = crate::core::rql::sequence::parse_nextval(&d.expression) {
                    sequenced.push((d.column.clone(), sequence, place));
                    overrides |= always;
                }
            }
            // `OVERRIDING SYSTEM VALUE` is for every column: beside another
            // `GENERATED ALWAYS` one that is given a value, which is refused,
            // each partition numbers its own rows.
            if overrides {
                use crate::core::rql::column_default::IdentityKind;
                let always: Vec<&String> = loaded
                    .schema
                    .defaults
                    .iter()
                    .filter(|d| !d.is_deleted && d.identity == Some(IdentityKind::Always))
                    .map(|d| &d.column)
                    .collect();
                let numbered = |c: &String| sequenced.iter().any(|(s, ..)| s == c);
                if always.iter().any(|c| !numbered(c) && named[..width].iter().any(|n| n.eq_ignore_ascii_case(c))) {
                    sequenced.retain(|(s, ..)| !always.contains(&s));
                    overrides = false;
                }
            }
        }
        for (_, sequence, place) in &sequenced {
            let numbers = match numbers_of(database, state, sequence, rows.len()).await? {
                Ok(numbers) => numbers,
                Err(e) => return Ok(Err(e)),
            };
            for (row, number) in rows.iter_mut().zip(numbers) {
                match place {
                    Some(at) => row[*at] = number,
                    None => row.push(number),
                }
            }
        }
        // What the tuples have behind the named columns.
        let behind: Vec<String> = appended
            .iter()
            .map(|column| parent.keys[*column].clone())
            .chain(sequenced.iter().filter(|(_, _, place)| place.is_none()).map(|(column, ..)| column.clone()))
            .collect();
        for (i, mut row) in rows.drain(..).enumerate() {
            let Some(partition) = parent.route(&keys[i]) else {
                // A value its column cannot hold is told first.
                let given: Vec<Vec<String>> = match &shape.source {
                    InsertSource::Values { tuples, .. } => tuples
                        .iter()
                        .map(|span| crate::core::sql_scan::split_top_level(&stmt[span.clone()], b',').into_iter().map(|p| p.trim().to_string()).collect())
                        .collect(),
                    InsertSource::Defaults { .. } => Vec::new(),
                    InsertSource::Query(_) => each_message(&wire)
                        .filter(|(kind, _)| *kind == b'D')
                        .take(number as usize + 1)
                        .map(|(_, message)| tuple_of(message))
                        .collect(),
                };
                if let Some(e) = Box::pin(unfit_value(database, state, loaded, &named, &given, !from_query)).await? {
                    return Ok(Err(e));
                }
                crate::core::rql::failing_row::at_tuple(&parent.name, i);
                return Ok(Err(no_partition(loaded, &texts[i])));
            };
            let at = match groups.iter().position(|g| g.name == partition.name) {
                Some(at) => at,
                None => {
                    statements.tables.push(partition.name.clone());
                    let (mut left_out, mut given) = (Vec::new(), Vec::new());
                    let mut tail = tail.to_string();
                    if !tail.trim().is_empty() && !attached::in_parents_order(database, loaded, &partition.name) {
                        let mut edits = match attached::returned_by_name(stmt, 0, target, loaded) {
                            Ok(edits) => edits,
                            Err(e) => return Ok(Err(e)),
                        };
                        edits.sort_by_key(|(span, _)| std::cmp::Reverse(span.start));
                        for (span, with) in edits.into_iter().filter(|(span, _)| span.start >= shape.tail) {
                            tail.replace_range(span.start - shape.tail..span.end - shape.tail, &with);
                        }
                    }
                    let mut tail = with_target(tail, &partition.name);
                    match parents_defaults(database, state, loaded, &partition.name).await {
                        Ok(differ) => {
                            tail = setting_parents_defaults(tail, &differ);
                            for (column, expression) in differ {
                                match named[..width].iter().position(|c| c.eq_ignore_ascii_case(&column)) {
                                    Some(at) => given.push((at, expression)),
                                    None if behind.iter().any(|c| c.eq_ignore_ascii_case(&column)) => {}
                                    None => left_out.push((column, expression)),
                                }
                            }
                        }
                        Err(e) => return Ok(Err(e)),
                    }
                    let name = partition.name.clone();
                    groups.push(Group { name, tuples: String::new(), count: 0, numbers: Vec::new(), left_out, given, tail });
                    groups.len() - 1
                }
            };
            let Group { name, tuples, count, numbers, left_out, given, tail } = &mut groups[at];
            for (at, expression) in given.iter().filter(|_| !from_query) {
                if let Some(piece) = row.get_mut(*at).filter(|p| p.eq_ignore_ascii_case("DEFAULT")) {
                    piece.clone_from(expression);
                }
            }
            row.extend(left_out.iter().map(|(_, expression)| expression.clone()));
            if *count > 0 {
                tuples.push_str(", ");
            }
            tuples.push('(');
            tuples.push_str(&row.join(", "));
            tuples.push(')');
            *count += 1;
            if returning {
                numbers.push(number);
            }
            number = number.wrapping_add(1);
            if in_turn || from_query && (*count >= most || tuples.len() >= ROUTED_BYTES) {
                let more: Vec<String> = behind.iter().cloned().chain(left_out.iter().map(|(c, _)| c.clone())).collect();
                let text = format!("{}{tuples} {tail}", head(name, &more, overrides));
                text_bytes += text.len() as u64;
                statements.texts.push(text);
                statements.into.push(name.clone());
                statements.rows.push(std::mem::take(numbers));
                tuples.clear();
                *count = 0;
            }
        }
        if let Err(e) = statements._room.reach(wire.len() as u64 + text_bytes) {
            return Ok(Err(engine(e)));
        }
        if !from_query || wire_at >= wire.len() {
            break;
        }
    }
    for Group { name, tuples, count, numbers, left_out, tail, .. } in groups {
        if count == 0 {
            continue;
        }
        let more: Vec<String> = appended
            .iter()
            .map(|column| parent.keys[*column].clone())
            .chain(sequenced.iter().filter(|(_, _, place)| place.is_none()).map(|(column, ..)| column.clone()))
            .chain(left_out.into_iter().map(|(column, _)| column))
            .collect();
        let head = head(&name, &more, overrides);
        statements.into.push(name);
        statements.texts.push(match head.ends_with("DEFAULT VALUES") {
            true => format!("{head} {tail}"),
            false => format!("{head}{tuples} {tail}"),
        });
        statements.rows.push(numbers);
    }
    if !returning {
        statements.rows.clear();
    }
    // A partition's own `DROP TABLE` does not lock the parent: one of these
    // may have gone since the rows were given their places.
    let mut wanted: Vec<(String, TableMode)> = Vec::new();
    for partition in &statements.into {
        if !wanted.iter().any(|(name, _)| name == partition) {
            wanted.push((partition.clone(), TableMode::RowExclusive));
        }
    }
    if let Err(e) = database.tables_for(&wanted, crate::core::mvcc::owner::ensure()).await {
        return Ok(Err(engine(e)));
    }
    if let Some((gone, _)) = wanted.iter().find(|(name, _)| !database.has_table(name)) {
        return Ok(Err(refuse("40001", format!("the partition \"{gone}\" was dropped while a row was written to it; run it again"))));
    }
    // (Each is run with its calls still in it, or its RETURNING list apart.)
    let apart = later.is_some();
    statements.later = later.and_then(super::trigger_exec::LaterCalls::but_values);
    Ok(Ok(match statements.texts.len() {
        1 if !apart => Rewrite::Text(statements.texts.remove(0)),
        counted => Rewrite::Many { statements, verb: "INSERT", counted },
    }))
}

/// What the engine refuses the first value of `rows` with that its column of
/// `named` cannot hold (22003, 22P02, 22001); `client` when a client wrote
/// them. Asked once a row has no partition: PostgreSQL computes a row before
/// it looks for one. A key that is an expression was computed already.
async fn unfit_value(
    database: &Arc<Database>,
    state: &mut SessionState,
    loaded: &Loaded,
    named: &[String],
    rows: &[Vec<String>],
    client: bool,
) -> io::Result<Option<Failure>> {
    let columns: Vec<Option<(&SchemaField, &str, bool)>> = named
        .iter()
        .map(|name| {
            let column = field(&loaded.fields, name)?;
            let cast = rounding_cast(column, &loaded.schema).or_else(|| cast_of(column))?;
            Some((column, cast, loaded.parent.keys.iter().any(|k| k.eq_ignore_ascii_case(name))))
        })
        .collect();
    let mut asked: Vec<(String, &str)> = Vec::new();
    let mut of: Vec<&SchemaField> = Vec::new();
    for row in rows {
        for (written, column) in row.iter().zip(&columns) {
            let Some((column, cast, key)) = *column else { continue };
            let fits = match dp::plain_literal(written) {
                Some(None) => true,
                Some(Some(value)) => match cast {
                    "smallint" => value.parse::<i16>().is_ok(),
                    "integer" => value.parse::<i32>().is_ok(),
                    "bigint" => value.parse::<i64>().is_ok(),
                    "text" => column.text_typmod().is_none(),
                    _ => false,
                },
                None => key || written.eq_ignore_ascii_case("DEFAULT"),
            };
            if !fits {
                asked.push((written.clone(), cast));
                of.push(column);
            }
        }
    }
    for (asked, of) in asked.chunks(VALUES_PER_QUERY).zip(of.chunks(VALUES_PER_QUERY)) {
        // (Its privileges were asked already, as a query's of the rows.)
        let was = std::mem::replace(&mut state.partition_internal, true);
        let ran = evaluate(database, state, asked, client).await;
        state.partition_internal = was;
        let values = match ran? {
            Ok(values) => values,
            Err(e) => return Ok(Some(e)),
        };
        for (column, value) in of.iter().zip(&values) {
            if column.db_type == crate::core::db_type::DbType::STRING
                && let Some(value) = value
                && let Err(e) = crate::core::rql::type_modifier::assign_bytes(column, value.as_bytes())
            {
                return Ok(Some(engine(e)));
            }
        }
    }
    Ok(None)
}

/// The most bytes of a query's rows taken apart at once, and of the tuples
/// one statement writes to a partition.
const ROUTED_BYTES: usize = 1 << 20;

/// What places each of `rows`: the values of the key columns, and those as
/// written, for a refusal's words.
type KeyValues = (Vec<Vec<Option<Scalar>>>, Vec<Vec<Option<String>>>);

/// The key values of `rows`, an `INSERT`'s tuples, which have a key column at
/// its place in `carried`, or leave it out: it has then its one of
/// `defaults`. A value that had to be computed is put in its row, so that
/// the one routed is the one stored; `appended` are the key columns put
/// behind the row for it.
async fn key_values(
    database: &Arc<Database>,
    state: &mut SessionState,
    loaded: &Loaded,
    defaults: &[Option<String>],
    carried: &[Option<usize>],
    rows: &mut [Vec<String>],
    appended: &mut Vec<usize>,
) -> io::Result<Result<KeyValues, Failure>> {
    let parent = &loaded.parent;
    let key_count = parent.keys.len();
    let default_of = |key: &String| loaded.schema.defaults.iter().find(|d| !d.is_deleted && d.column.eq_ignore_ascii_case(key));
    // Each row's key values, read here when a value is a plain literal,
    // else by the engine; and as written, for a refusal's words.
    let mut keys: Vec<Vec<Option<Scalar>>> = vec![vec![None; key_count]; rows.len()];
    let mut texts: Vec<Vec<Option<String>>> = vec![vec![None; key_count]; rows.len()];
    for column in 0..key_count {
        let kind = loaded.kinds[column];
        // The row, the expression, and whether the client wrote it (the
        // column's default otherwise).
        let mut asked: Vec<(usize, String, bool)> = Vec::new();
        for (i, row) in rows.iter().enumerate() {
            if i % 4096 == 0
                && let Some(reason) = crate::core::cancel::tripped()
            {
                return Ok(Err(engine(reason.eval_error().as_str().to_string())));
            }
            let written = carried[column].and_then(|at| row.get(at)).filter(|e| !e.eq_ignore_ascii_case("DEFAULT"));
            let client = written.is_some();
            let expression = match written {
                Some(e) => e.clone(),
                None => defaults[column].clone().unwrap_or_else(|| "NULL".to_string()),
            };
            // Known here: the tuple is kept as it is, and a key it leaves
            // out is the same default when the engine stores the row.
            match dp::plain_literal(&expression) {
                Some(None) => {}
                Some(Some(inner)) => match read_plain(kind, &inner).filter(|_| !may_round(loaded.casts[column], &inner)) {
                    Some(scalar) => {
                        keys[i][column] = Some(scalar);
                        texts[i][column] = Some(inner);
                    }
                    None => asked.push((i, expression, client)),
                },
                None => asked.push((i, expression, client)),
            }
        }
        if asked.is_empty() {
            continue;
        }
        // A default that reads a table reads it as the role that writes.
        if asked.iter().any(|(_, _, client)| !client)
            && let Some(d) = default_of(&parent.keys[column])
            && crate::core::rql::table_defaults::reads(database.id, d)
            && let Err(e) =
                crate::core::rql::table_defaults::allowed(database, d, state.current_tx().unwrap_or(crate::core::mvcc::transaction::FROZEN_TX)).await
        {
            return Ok(Err(engine(e)));
        }
        let cast = loaded.casts[column];
        let mut values: Vec<Option<String>> = vec![None; asked.len()];
        for client in [true, false] {
            let part: Vec<usize> = (0..asked.len()).filter(|n| asked[*n].2 == client).collect();
            let expressions: Vec<(String, &str)> = part.iter().map(|n| (asked[*n].1.clone(), cast)).collect();
            // (Its privileges were asked already, as a query's above.)
            let was = std::mem::replace(&mut state.partition_internal, true);
            let ran = evaluate(database, state, &expressions, client).await;
            state.partition_internal = was;
            match ran? {
                Ok(found) => part.into_iter().zip(found).for_each(|(n, value)| values[n] = value),
                Err(e) => return Ok(Err(e)),
            }
        }
        let mut pushed = false;
        for ((i, _, _), value) in asked.iter().zip(values) {
            keys[*i][column] = match &value {
                None => None,
                Some(text) => match Scalar::parse(kind, text) {
                    Some(scalar) => Some(scalar),
                    None => {
                        return Ok(Err(refuse("22P02", format!("the partition key value {text:?} cannot be read as the key column's type"))));
                    }
                },
            };
            // The value routed is the value stored.
            let text = literal(&value, Some(cast));
            match carried[column] {
                Some(at) if rows[*i].len() > at => rows[*i][at] = text,
                _ => {
                    rows[*i].push(text);
                    pushed = true;
                }
            }
            texts[*i][column] = value;
        }
        // (Every row leaves out the same ones.)
        if pushed && !appended.contains(&column) {
            appended.push(column);
        }
    }
    Ok(Ok((keys, texts)))
}

/// A query's value as it is written into its column in a routed `VALUES`
/// row. A text, a whole number and a boolean are written bare: the column
/// they go into gives them the type a cast would, and a row of bare values
/// is read far faster than a row of casts. Every other type keeps its cast.
/// One of the type `oid` that the assignment changes is cast from it: a
/// fraction is rounded into an integer, a boolean's text is a word.
fn routed_literal(value: &Option<String>, oid: u32, cast: Option<&str>) -> String {
    match (value, cast) {
        (None, _) => "NULL".to_string(),
        (Some(v), Some("text")) if oid == 16 => if v == "t" { "'true'" } else { "'false'" }.to_string(),
        (Some(v), Some("text")) => format!("'{}'", v.replace('\'', "''")),
        (Some(v), Some("smallint" | "integer" | "bigint")) if whole_number(v) => v.clone(),
        (Some(_), Some(to @ ("smallint" | "integer" | "bigint"))) if matches!(oid, 700 | 701 | 1700) => {
            format!("CAST({} AS {to})", literal(value, super::trigger_exec::cast_of_oid(oid)))
        }
        _ => literal(value, cast),
    }
}

/// `-?[0-9]{1,18}`: a number every integer column reads as itself.
fn whole_number(v: &str) -> bool {
    let digits = v.strip_prefix('-').unwrap_or(v);
    !digits.is_empty() && digits.len() <= 18 && digits.bytes().all(|b| b.is_ascii_digit())
}

/// The parenthesised queries of `text`, each between its parentheses, in the
/// order they open; one inside another comes after it.
pub(super) fn queries_within(text: &str) -> Vec<std::ops::Range<usize>> {
    use crate::core::sql_scan::{skip_comment, skip_quoted, starts_with_keyword};
    let bytes = text.as_bytes();
    let mut found: Vec<std::ops::Range<usize>> = Vec::new();
    // For each parenthesis still open, where its query is in `found`.
    let mut open: Vec<Option<usize>> = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        let c = bytes[i];
        if let Some(end) = skip_comment(bytes, i) {
            i = end;
            continue;
        }
        if c == b'\'' || c == b'"' || (c == b'$' && crate::core::sql_scan::dollar_tag_len(bytes, i).is_some()) {
            i = skip_quoted(bytes, i).unwrap_or(bytes.len());
            continue;
        }
        if c == b'(' {
            let body = text[i + 1..].trim_start();
            let query = starts_with_keyword(body, "SELECT") || starts_with_keyword(body, "WITH");
            open.push(query.then_some(found.len()));
            if query {
                found.push(i + 1..i + 1);
            }
        } else if c == b')'
            && let Some(Some(at)) = open.pop()
        {
            found[at].end = i;
        }
        i += 1;
    }
    found.retain(|q| q.end > q.start);
    found
}

/// Whether running `query` twice may give two answers, or change what the
/// second reads: a volatile call, a sequence moved, rows locked.
fn answers_anew(database: &Database, query: &str) -> bool {
    use crate::core::sql_scan::contains_ignore_ascii_case as holds;
    crate::core::rql::replicated_values::calls_volatile(query)
        || crate::core::rql::generated::moves_a_sequence(query)
        || (holds(query, b" for ") && (holds(query, b"update") || holds(query, b"share")))
        || (database.has_table(crate::core::rql::functions::FUNCTION_TABLE)
            && crate::core::rql::stored_calls::calls_volatile(database.id, query))
}

/// The most rows a query worked out once is written back into its statement
/// as. More are kept in a relation made for the statement.
const ROWS_KEPT: usize = if cfg!(test) { 500 } else { 10_000 };

/// `rows` as a query that gives them, with their names and types.
fn as_constant_query(rows: &super::trigger_exec::Rows) -> String {
    let casts: Vec<Option<String>> = rows
        .types
        .iter()
        .map(|oid| match super::trigger_exec::cast_of_oid(*oid) {
            Some(cast) => Some(cast.to_string()),
            None => crate::pg_params::array_element_oid(*oid as i32)
                .and_then(|element| super::trigger_exec::cast_of_oid(element as u32))
                .map(|cast| format!("{cast}[]")),
        })
        .collect();
    let row = |values: &[Option<String>]| -> Vec<String> {
        values.iter().zip(&casts).map(|(value, cast)| literal(value, cast.as_deref())).collect()
    };
    let named = |values: Vec<String>| -> String {
        values.iter().zip(&rows.names).map(|(v, name)| format!("{v} AS {}", quote_ident(name))).collect::<Vec<_>>().join(", ")
    };
    match rows.rows.as_slice() {
        [] => format!("SELECT {} WHERE FALSE", named(row(&vec![None; rows.names.len()]))),
        [one] => format!("SELECT {}", named(row(one))),
        many => {
            let places: Vec<String> = (1..=rows.names.len()).map(|n| format!("__c{n}")).collect();
            let tuples = many.iter().map(|r| format!("({})", row(r).join(", "))).collect::<Vec<_>>().join(", ");
            format!("SELECT {} FROM (VALUES {tuples}) AS __v({})", named(places.clone()), places.join(", "))
        }
    }
}

/// `rows`, which the statement of the open block goes on with, as a query that
/// gives them. Many are kept in a relation, which `temps` then names: who
/// calls this drops it when the statement is done.
pub(super) async fn kept_query(
    database: &Arc<Database>,
    tx: Option<TxId>,
    rows: &super::trigger_exec::Rows,
    temps: &mut Vec<String>,
) -> Result<String, Failure> {
    use crate::core::rql::cte;
    if rows.rows.len() <= ROWS_KEPT || rows.names.is_empty() {
        return Ok(as_constant_query(rows));
    }
    let Some(tx) = tx else {
        return Err(engine("the rows of a subquery were kept outside a transaction".to_string()));
    };
    // The values, and the messages they came in.
    let bytes = rows.rows.iter().flatten().map(|v| 32 + 2 * v.as_ref().map_or(0, String::len) as u64).sum::<u64>();
    let mut room = crate::core::large_memory::Growth::default();
    room.reach(bytes).map_err(engine)?;
    let types: Vec<String> = rows
        .types
        .iter()
        .map(|oid| match super::trigger_exec::cast_of_oid(*oid) {
            Some("bpchar") => "text".to_string(),
            Some(cast) => cast.to_string(),
            None => crate::pg_params::array_element_oid(*oid as i32)
                .and_then(|element| super::trigger_exec::cast_of_oid(element as u32))
                .map_or_else(|| "text".to_string(), |cast| format!("{cast}[]")),
        })
        .collect();
    let places: Vec<String> = (1..=rows.names.len()).map(|n| format!("__c{n}")).collect();
    let columns: Vec<String> = places.iter().zip(&types).map(|(place, of)| format!("{place} {of}")).collect();
    let temp = cte::temp_name_for("kept", &rows.names.join(","), temps.len());
    cte::create_temporary(&format!("CREATE TABLE {temp} ({})", columns.join(", ")), database, tx).await.map_err(engine)?;
    temps.push(temp.clone());
    let places = places.join(", ");
    for some in rows.rows.chunks(1_000) {
        crate::core::cancel::go_on().map_err(engine)?;
        let tuples: Vec<String> = some
            .iter()
            .map(|row| format!("({})", row.iter().zip(&types).map(|(v, of)| literal(v, Some(of.as_str()))).collect::<Vec<_>>().join(", ")))
            .collect();
        let insert = format!("INSERT INTO {temp} ({places}) VALUES {}", tuples.join(", "));
        crate::core::rql::executor::run_statement(&insert, database, tx).await.map_err(engine)?;
    }
    let named: Vec<String> = rows.names.iter().enumerate().map(|(n, name)| format!("__c{} AS {}", n + 1, quote_ident(name))).collect();
    Ok(format!("SELECT {} FROM {temp}", named.join(", ")))
}

/// Works out once each query inside a fanned-out write that reads nothing of
/// the row and answers anew each time it is run (`SET r = (SELECT
/// random())`), and writes its rows in its place in every partition's
/// statement: run by each, `r` had as many values as there are partitions.
///
/// The statements differ in their target's name alone, which stands before
/// all of them: a place is told from the end. The items of a `WITH`, which
/// stand before it and are the same in all, are worked out first.
async fn work_out_once(
    database: &Arc<Database>,
    state: &mut SessionState,
    statements: &mut [String],
    temps: &mut Vec<String>,
) -> io::Result<Result<(), Failure>> {
    let Some(first) = statements.first() else { return Ok(Ok(())) };
    let start = if statements.len() < 2 { 0 } else { after_with(first) };
    if statements.len() < 2
        || !(start > 0 || crate::core::sql_scan::contains_ignore_ascii_case(first, b"select"))
        || !answers_anew(database, first)
    {
        return Ok(Ok(()));
    }
    let first = first.clone();
    let (written_with, write) = first.split_at(start);
    let with = match Box::pin(items_once(database, state, written_with, &first, temps)).await? {
        Ok(None) => written_with.to_string(),
        Ok(Some(with)) => {
            for statement in statements.iter_mut() {
                let Some(rest) = statement.strip_prefix(written_with) else {
                    return Ok(Err(refuse("0A000", "a WITH query of this write of a partitioned table cannot be worked out once")));
                };
                *statement = format!("{with}{rest}");
            }
            with
        }
        Err(e) => return Ok(Err(e)),
    };
    let with = with.as_str();
    let queries = queries_within(write);
    // With the row's columns that a query names bare told from its own, which
    // may be those of an item of the `WITH`.
    let qualified = crate::core::rql::outer_columns::qualify_in(database, &first);
    let read = match &qualified {
        Some(text) if start == 0 || after_with(text) > 0 => &text[after_with(text)..],
        _ => write,
    };
    let read_queries = queries_within(read);
    if read_queries.len() != queries.len() {
        return Ok(Ok(()));
    }
    let mut edits: Vec<(std::ops::Range<usize>, String)> = Vec::new();
    // The rows that `SET (a, b) = (SELECT …)` takes its columns from, each by
    // its query, which every column has whole.
    let mut given: Vec<(String, super::trigger_exec::Rows)> = Vec::new();
    // Where the last query ends that reads the row.
    let mut for_each_row = 0usize;
    for (query, as_read) in queries.iter().zip(&read_queries) {
        if edits.last().is_some_and(|(done, _)| query.start < done.end) {
            continue;
        }
        let body = &write[query.clone()];
        if !answers_anew(database, body) {
            continue;
        }
        if crate::core::rql::subquery::is_correlated(&read[as_read.clone()]) {
            for_each_row = for_each_row.max(query.end);
            continue;
        }
        // What a query that is run for each row reads its rows from is run
        // each time too.
        let before = write[..query.start - 1].trim_end();
        let word = before.rsplit(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).next().unwrap_or("");
        if query.start < for_each_row && ["FROM", "JOIN", "LATERAL"].iter().any(|w| word.eq_ignore_ascii_case(w)) {
            continue;
        }
        let alone = |body: &str| match with.is_empty() {
            true => body.trim().to_string(),
            false => format!("{with} SELECT * FROM ({body}) AS __q"),
        };
        if let Some((column, row)) = crate::core::sql_scan::row_value_at(body) {
            let at = match given.iter().position(|(asked, _)| *asked == row) {
                Some(at) => at,
                None => match Box::pin(rows_of(database, state, &alone(&row))).await? {
                    Ok(rows) => {
                        given.push((row, rows));
                        given.len() - 1
                    }
                    Err(e) => return Ok(Err(e)),
                },
            };
            match kept_query(database, state.current_tx(), &column_of(&given[at].1, column - 1), temps).await {
                Ok(kept) => edits.push((query.clone(), kept)),
                Err(e) => return Ok(Err(e)),
            }
            continue;
        }
        match Box::pin(rows_once(database, state, &alone(body), temps)).await? {
            Ok(kept) => edits.push((query.clone(), kept)),
            Err(e) => return Ok(Err(e)),
        }
    }
    if edits.is_empty() {
        return Ok(Ok(()));
    }
    let tail = write.len() - edits[0].0.start;
    for statement in statements.iter_mut() {
        if statement.len() < tail || statement.as_bytes()[statement.len() - tail..] != write.as_bytes()[write.len() - tail..] {
            return Ok(Err(refuse("0A000", "a subquery of this write of a partitioned table cannot be worked out once")));
        }
        let mut text = statement[..statement.len() - tail].to_string();
        let mut at = edits[0].0.start;
        for (range, constant) in &edits {
            text.push_str(&write[at..range.start]);
            text.push_str(constant);
            at = range.end;
        }
        text.push_str(&write[at..]);
        *statement = text;
    }
    Ok(Ok(()))
}

/// The rows of `sql`, a part of a fanned-out write, as [`kept_query`] has them.
async fn rows_once(
    database: &Arc<Database>,
    state: &mut SessionState,
    sql: &str,
    temps: &mut Vec<String>,
) -> io::Result<Result<String, Failure>> {
    Ok(match rows_of(database, state, sql).await? {
        Ok(rows) => kept_query(database, state.current_tx(), &rows, temps).await,
        Err(e) => Err(e),
    })
}

/// The column of `rows` at the place `at`.
fn column_of(rows: &super::trigger_exec::Rows, at: usize) -> super::trigger_exec::Rows {
    super::trigger_exec::Rows {
        names: rows.names.get(at).cloned().into_iter().collect(),
        types: rows.types.get(at).copied().into_iter().collect(),
        rows: rows.rows.iter().map(|row| row.get(at).cloned().into_iter().collect()).collect(),
        description: None,
        data: Vec::new(),
    }
}

/// The rows of `sql`, a part of a fanned-out write.
async fn rows_of(
    database: &Arc<Database>,
    state: &mut SessionState,
    sql: &str,
) -> io::Result<Result<super::trigger_exec::Rows, Failure>> {
    let was = std::mem::replace(&mut state.partition_internal, true);
    let ran = query_as_caller(database, state, sql, &[]).await;
    state.partition_internal = was;
    Ok(match ran? {
        Ok(rows) => Ok(rows),
        Err(message) => Err(match state.statement_sqlstate.clone() {
            Some(code) if code != "XX000" && state.statement_failed => (code, message),
            _ => engine(message),
        }),
    })
}

/// `with`, the `WITH` that `first` begins with, whose items that answer anew
/// each time they are run have been run and stand as their rows; `None` when
/// it has none. Run by each partition's statement, `random()` gave each its
/// own rows, and a `FOR UPDATE SKIP LOCKED` took others for the second one
/// where the first had changed what it asks for.
async fn items_once(
    database: &Arc<Database>,
    state: &mut SessionState,
    with: &str,
    first: &str,
    temps: &mut Vec<String>,
) -> io::Result<Result<Option<String>, Failure>> {
    if with.is_empty() || !answers_anew(database, with) {
        return Ok(Ok(None));
    }
    let Ok(Some((defs, _))) = crate::core::rql::cte::split_with(first) else { return Ok(Ok(None)) };
    let items = with_items(first);
    if items.len() != defs.len() {
        return Ok(Err(refuse("0A000", "a WITH query of this write of a partitioned table cannot be worked out once")));
    }
    let mut out = String::with_capacity(with.len());
    let mut copied = 0;
    for ((_, body, _), def) in items.into_iter().zip(&defs) {
        if !answers_anew(database, &with[body.clone()]) {
            continue;
        }
        out.push_str(&with[copied..body.start]);
        copied = body.end;
        // With those before it, which it may read.
        let sql = format!("{out}{}) SELECT * FROM {}", &with[body.clone()], crate::core::rql::cte::written_name(&def.name));
        match Box::pin(rows_once(database, state, &sql, temps)).await? {
            Ok(kept) => out.push_str(&kept),
            Err(e) => return Ok(Err(e)),
        }
    }
    if copied == 0 {
        return Ok(Ok(None));
    }
    out.push_str(&with[copied..]);
    Ok(Ok(Some(out)))
}

/// Runs the statements of a [`Rewrite::Many`] in one block and answers as
/// the one statement they stand for: one description, every row, one count.
pub(super) async fn run_many<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    statements: Statements,
    verb: &'static str,
    counted: usize,
    result_formats: &[i16],
    omit_description: bool,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let own_block = match begin_own(database, state).await? {
        Ok(own) => own,
        Err((code, message)) => return fail_statement(state, stream, &code, &message).await,
    };
    if own_block && let Some(tx) = state.current_tx() {
        crate::core::rql::statement_snapshot::hand_over(&database.transactions, tx);
    }
    // (An INSERT's rows are worked out before they are routed.)
    let mut statements = statements;
    let mut temps: Vec<String> = Vec::new();
    if verb != "INSERT"
        && let Err(failure) = Box::pin(work_out_once(database, state, &mut statements.texts[..counted], &mut temps)).await?
    {
        drop_kept(database, state.current_tx(), &temps).await;
        return finish(database, state, stream, own_block, Err(failure), &[]).await;
    }
    // A query in the `RETURNING` of each reads as before the first of them,
    // but for a function's that is to see the rows written before each.
    let several = statements.texts.len() > 1;
    let opened = statements.texts.first().filter(|_| several && !statements.goes.returning);
    let opened = opened.and_then(|first| super::trigger_exec::open_returning_mark(database, state, first, None));
    let (mark, began) = opened.unzip();
    // The triggers and the foreign keys' actions of all of them, once each has
    // written its rows, and those that move to another partition are there:
    // what references one finds it nowhere before.
    let each: analytics::Boxed<'_, io::Result<Ran>> = if verb != "INSERT" && statements.texts.len() > 1 {
        let (statements, state) = (&statements, &mut *state);
        Box::pin(async move {
            let whole = super::trigger_exec::OverPartitions::new();
            let part = run_each(database, &mut *state, statements, verb, counted, result_formats, omit_description);
            let mut ran = whole.within(part).await?;
            if ran.result.is_ok() {
                ran.result = whole.end(database, state).await?;
            }
            Ok(ran)
        })
    } else {
        run_each(database, state, &statements, verb, counted, result_formats, omit_description)
    };
    let each: analytics::Boxed<'_, io::Result<Ran>> = match began {
        Some(began) => Box::pin(super::trigger_exec::returning_as_of(Some(began), each)),
        None => each,
    };
    use crate::core::rql::executor;
    let mut checks = executor::ChecksLeft::default();
    let mut ran = if verb == "INSERT" && several {
        as_one_insert(database, &statements, each).await?
    } else if several && !executor::every_check_waits() {
        (executor::one_write_of_partitions(&mut checks, each).await?, None)
    } else {
        (each.await?, None)
    };
    if let Some(mark) = mark {
        super::trigger_exec::close_mark(database, state, mark, ran.0.result.is_ok());
    }
    if ran.0.result.is_ok() && !checks.is_empty() {
        ran.0.result = Box::pin(ask_of_foreign_keys(database, state, &mut checks)).await?;
    }
    if ran.0.result.is_ok()
        && let Some(deferred) = ran.1.filter(|d| !d.is_empty())
        && let Some(tx) = state.current_tx()
        && let Err(e) = crate::core::rql::executor::check_deferred_self_references_in_txn(database, deferred, tx).await
    {
        ran.0.result = Err(engine(e));
    }
    drop_kept(database, state.current_tx(), &temps).await;
    let Ran { out, total, result } = ran.0;
    let tag = if verb == "INSERT" { format!("INSERT 0 {total}") } else { format!("{verb} {total}") };
    finish(database, state, stream, own_block, result.map(|()| tag), &out).await
}

/// Drops the relations [`kept_query`] made.
pub(super) async fn drop_kept(database: &Arc<Database>, tx: Option<TxId>, temps: &[String]) {
    if let Some(tx) = tx.filter(|_| !temps.is_empty()) {
        Box::pin(crate::core::rql::cte::drop_temps(database, temps, tx)).await;
    }
}

/// What an `UPDATE` or `DELETE` of several partitions left to its foreign
/// keys (`executor::one_write_of_partitions`): what they ask, what they do,
/// and the triggers of the tables they do it to.
async fn ask_of_foreign_keys(
    database: &Arc<Database>,
    state: &mut SessionState,
    checks: &mut crate::core::rql::executor::ChecksLeft,
) -> io::Result<Result<(), Failure>> {
    let Some(tx) = state.current_tx() else {
        return Ok(Err(engine("a write's foreign keys were checked outside its transaction".to_string())));
    };
    let asked = async {
        checks.check_children(database, tx).await?;
        checks.check_parents(database, tx).await
    };
    let (asked, held) = crate::core::rql::triggers::holding(false, asked).await;
    if let Err(e) = asked {
        return Ok(Err(engine(e)));
    }
    Box::pin(super::trigger_exec::act_on_held(database, state, held)).await
}

/// What the statements of a [`Rewrite::Many`] gave: the messages for the
/// client, and the rows counted.
struct Ran {
    out: Vec<u8>,
    total: u64,
    result: Result<(), Failure>,
}

/// Runs `each`, the statements one `INSERT` became, as the one it is: a row
/// that would update one of another statement's is refused, a default that is
/// one value is worked out once, and a row may name one of a later statement
/// as its parent. The keys asked again when all are written are returned.
async fn as_one_insert(
    database: &Arc<Database>,
    statements: &Statements,
    each: analytics::Boxed<'_, io::Result<Ran>>,
) -> io::Result<(Ran, Option<crate::core::rql::executor::DeferredSelfReferences>)> {
    use crate::core::rql::{executor, triggers::may_have_triggers};
    // A trigger's function may write the same tables by statements of its own.
    let mut fires = false;
    for table in &statements.tables {
        fires = fires || may_have_triggers(database, table).await;
    }
    let each: analytics::Boxed<'_, io::Result<Ran>> = if fires {
        each
    } else {
        let known = executor::InsertPieces::of(statements.tables.clone());
        Box::pin(async move { executor::pieces_of_one_insert(known, each).await.0 })
    };
    if !database.may_reference_itself() {
        return Ok((each.await?, None));
    }
    Ok(match executor::statement_foreign_keys_scope(each).await {
        Ok((ran, deferred)) => (ran?, Some(deferred)),
        Err(ran) => (ran?, None),
    })
}

/// The statements of [`run_many`], one after the other in the session's
/// block. Boxed with its type hidden: a statement is run from inside one.
fn run_each<'a>(
    database: &'a Arc<Database>,
    state: &'a mut SessionState,
    statements: &'a Statements,
    verb: &'static str,
    counted: usize,
    result_formats: &'a [i16],
    omit_description: bool,
) -> analytics::Boxed<'a, io::Result<Ran>> {
    Box::pin(run_each_of(database, state, statements, verb, counted, result_formats, omit_description))
}

async fn run_each_of(
    database: &Arc<Database>,
    state: &mut SessionState,
    statements: &Statements,
    verb: &'static str,
    counted: usize,
    result_formats: &[i16],
    omit_description: bool,
) -> io::Result<Ran> {
    let mut out = Vec::<u8>::new();
    // The rows returned, when each has a place among them: where each is in
    // `rows_out`, by the row's number.
    let mut rows_out = Vec::<u8>::new();
    let mut placed: Vec<(u32, std::ops::Range<usize>)> = Vec::new();
    let mut in_order = !statements.rows.is_empty();
    let mut room = crate::core::large_memory::Growth::default();
    let mut described = false;
    let mut total: u64 = 0;
    let mut result: Result<(), Failure> = Ok(());
    let several = verb == "INSERT" && statements.texts.len() > 1;
    state.pieces_upserted = several.then(Default::default);
    // Where some partitions have triggers, the statements of the others know
    // of each other here; elsewhere all do (`as_one_insert`).
    let mut without_triggers: Vec<String> = Vec::new();
    if several {
        for table in &statements.tables {
            if !crate::core::rql::triggers::may_have_triggers(database, table).await {
                without_triggers.push(table.clone());
            }
        }
    }
    let mixed = several && without_triggers.len() < statements.tables.len();
    // The rows an UPDATE moves have been through their triggers as they were
    // written (`moved_rows`): none fires as they are taken on.
    let mut told = Vec::new();
    if verb == "UPDATE"
        && database.has_table(crate::core::rql::triggers::TRIGGER_TABLE)
        && let Some(first) = statements.texts.get(counted)
        && let Some(parent) = lock_set::relation_references(first).into_iter().find(|r| r.is_written())
    {
        let names = dp::partition_names(database, &parent.name, state.current_tx());
        match crate::core::rql::statement_snapshot::apart(names).await {
            Ok(names) => told = names,
            Err(e) => return Ok(Ran { out, total, result: Err(engine(e)) }),
        }
    }
    let mut pieces = mixed.then(|| crate::core::rql::executor::InsertPieces::of(without_triggers.clone()));
    for (at_statement, sql) in statements.texts.iter().enumerate() {
        let own_count = at_statement < counted;
        // Its time is up, or its client gone: asked here too, since a
        // partition's short statement may end before it asks.
        if let Some(reason) = crate::core::cancel::tripped() {
            result = Err(engine(reason.eval_error().as_str().to_string()));
            break;
        }
        let mut sink = std::io::Cursor::new(Vec::<u8>::new());
        // The session's own statement still (its row-level security and its
        // triggers apply to the partition), only not planned here again and
        // not asked for the parent's privilege twice.
        let was = std::mem::replace(&mut state.partition_internal, true);
        // Moving the rows a key's UPDATE sent elsewhere is the engine's own
        // work: held to the role, a row its UPDATE put past its SELECT
        // policy was not found, and stayed in a partition that must not
        // have it.
        let was_view = (state.view_internal, state.client_text);
        if verb == "UPDATE" && !own_count {
            (state.view_internal, state.client_text) = (true, false);
        }
        let was_capturing = std::mem::replace(&mut state.native_capture, false);
        let kept_result = state.native_result.take();
        state.names_resolved = true;
        state.goes_next = own_count.then_some(statements.goes);
        state.later_next = statements.later.clone().filter(|_| own_count);
        // Nor is it held to the views the client wrote through, and their
        // owner's policies: the UPDATE of each partition was. Held to them,
        // the copy was refused, or the row left where it was as well.
        state.through = if own_count { statements.through.clone() } else { None };
        let fired_before = state.triggers_suppressed.len();
        if !own_count {
            state.triggers_suppressed.extend(told.iter().cloned());
        }
        let one = internal_run(Box::pin(execute_single_statement(database, state, &mut sink, sql, result_formats, omit_description)));
        let ran = if !own_count && verb == "UPDATE" {
            // Moved as the statement left them, and no foreign key's business.
            crate::core::rql::statement_snapshot::apart(dp::rows_that_move(sql, one)).await
        } else if !own_count {
            // Rows are moved as the statement left them, not as it read them.
            crate::core::rql::statement_snapshot::apart(one).await
        } else if verb == "UPDATE" {
            // And until then one may stand where its new key does not belong.
            dp::rows_may_move(sql, one).await
        } else if mixed
            && statements.into.get(at_statement).is_some_and(|into| without_triggers.contains(into))
            && let Some(known) = pieces.take()
        {
            let (ran, known) = crate::core::rql::executor::pieces_of_one_insert(known, Box::pin(one)).await;
            pieces = Some(known);
            ran
        } else {
            one.await
        };
        state.names_resolved = false;
        state.goes_next = None;
        state.later_next = None;
        state.through = None;
        state.triggers_suppressed.truncate(fired_before);
        state.native_capture = was_capturing;
        state.native_result = kept_result;
        state.partition_internal = was;
        (state.view_internal, state.client_text) = was_view;
        if ran.is_err() {
            state.pieces_upserted = None;
        }
        ran?;
        if state.statement_failed {
            let message = state.statement_error.clone().unwrap_or_else(|| "statement failed".to_string());
            // Its own code, as answered: worked out again from the words it
            // was XX000 for a routing failure's 23514.
            result = Err(match state.statement_sqlstate.clone() {
                Some(code) if code != "XX000" => (code, message),
                _ => engine(message),
            });
            break;
        }
        let numbers = statements.rows.get(at_statement).map_or(&[][..], Vec::as_slice);
        let mut returned = 0;
        let bytes = sink.get_ref();
        let mut at = 0;
        while at + 5 <= bytes.len() {
            let len = u32::from_be_bytes([bytes[at + 1], bytes[at + 2], bytes[at + 3], bytes[at + 4]]) as usize;
            let end = (at + 1 + len).min(bytes.len());
            let message = &bytes[at..end];
            match bytes[at] {
                b'T' => {
                    if !described {
                        out.extend_from_slice(message);
                        described = true;
                    }
                }
                b'C' if !own_count => {}
                b'C' => {
                    let tag = String::from_utf8_lossy(&message[5..]);
                    total += tag.trim_end_matches('\0').rsplit(' ').next().and_then(|n| n.parse::<u64>().ok()).unwrap_or(0);
                }
                b'D' if !statements.rows.is_empty() => {
                    let from = rows_out.len();
                    rows_out.extend_from_slice(message);
                    placed.push((numbers.get(returned).copied().unwrap_or(u32::MAX), from..rows_out.len()));
                    returned += 1;
                }
                // An empty query's or a ready's are not this statement's.
                b'Z' | b'I' => {}
                _ => out.extend_from_slice(message),
            }
            at = end.max(at + 5);
        }
        // (A row an `ON CONFLICT` skipped is not told from the others: the
        // rows are then left partition by partition.)
        in_order &= returned == numbers.len();
        // Twice the rows: they are put in their order in a copy.
        if let Err(e) = room.reach(out.len() as u64 + 2 * rows_out.len() as u64) {
            result = Err(engine(e));
            break;
        }
    }
    state.pieces_upserted = None;
    if in_order {
        placed.sort_unstable_by_key(|(number, _)| *number);
    }
    out.reserve(rows_out.len());
    for (_, row) in placed {
        out.extend_from_slice(&rows_out[row]);
    }
    Ok(Ran { out, total, result })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_defaults_a_set_assigns() {
        let found = |sql: &str| {
            let set = defaults_set(sql);
            assert!(set.iter().all(|(_, span)| sql[span.clone()].eq_ignore_ascii_case("default")), "{sql}");
            set.into_iter().map(|(column, _)| column).collect::<Vec<_>>()
        };
        assert_eq!(found("UPDATE t SET a = DEFAULT, b = coalesce(b, 1), t.c = default WHERE d = 1"), ["a", "c"]);
        assert_eq!(found("UPDATE t SET (a, b, c) = (1, DEFAULT, f(2, 3)), d = DEFAULT FROM u"), ["b", "d"]);
        assert_eq!(found("ON CONFLICT (id) DO UPDATE SET (a, b) = ROW (DEFAULT, 2) RETURNING a"), ["a"]);
        assert!(found("UPDATE t SET a = 'DEFAULT', b = (SELECT max(x) FROM u) WHERE c = 1").is_empty());
        assert!(found("INSERT INTO t VALUES (DEFAULT)").is_empty());
    }

    #[test]
    fn a_query_that_reads_nothing_outside_itself_is_found() {
        let found = |sql: &str| derived_queries(sql).into_iter().map(|r| sql[r].to_string()).collect::<Vec<_>>();
        assert_eq!(found("SELECT count(*) FROM (SELECT a FROM t GROUP BY a) q"), ["SELECT a FROM t GROUP BY a"]);
        assert_eq!(found("SELECT * FROM u JOIN (SELECT a FROM t) q ON q.a = u.a"), ["SELECT a FROM t"]);
        assert_eq!(found("WITH w AS MATERIALIZED (SELECT a FROM t), x(b) AS (SELECT 1) SELECT * FROM w"), ["SELECT a FROM t", "SELECT 1"]);
        assert_eq!(found("SELECT * FROM (SELECT * FROM (SELECT a FROM t) i) o"), ["SELECT a FROM t", "SELECT * FROM (SELECT a FROM t) i"]);
        for correlated in [
            "SELECT (SELECT max(a) FROM t WHERE t.b = u.b) FROM u",
            "SELECT (SELECT n FROM (SELECT count(*) AS n FROM t WHERE t.b = u.b) q) FROM u",
            "SELECT * FROM u, LATERAL (SELECT a FROM t WHERE t.b = u.b) q",
            "SELECT * FROM u JOIN LATERAL (SELECT a FROM t WHERE t.b = u.b) q ON true",
            "SELECT extract(epoch FROM (SELECT max(ts) FROM t WHERE t.b = u.b)) FROM u",
            "SELECT * FROM u WHERE u.a IS DISTINCT FROM (SELECT max(a) FROM t WHERE t.b = u.b)",
            "SELECT * FROM u WHERE EXISTS (SELECT 1 FROM t WHERE t.b = u.b)",
        ] {
            assert!(found(correlated).is_empty(), "{correlated}");
        }
    }
}
