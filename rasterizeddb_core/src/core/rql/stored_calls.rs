//! The calls of `CREATE FUNCTION` functions in what a table stores: a
//! `DEFAULT`, a `CHECK`, a `GENERATED` expression, an expression index's key.
//!
//! A statement's calls are put in as the functions' bodies before it is
//! planned (`rql::functions`). A declaration went the same way, so the table
//! kept the body the function had that day: `CREATE OR REPLACE FUNCTION`
//! changed nothing for it, a dump printed `__rdb_js('…', '<hex>')`, and after
//! a restart a JavaScript body that had been replaced was refused, and the
//! table took no more writes.
//!
//! # What is kept
//!
//! Both texts. `written` is the client's own (`f(a)`): it is what a client is
//! shown, and what is resolved with the functions as they are when a row is
//! written ([`current`]). `expression` is the text with the calls put in, as
//! before: what is evaluated where the database's functions are not known.
//!
//! A call of a name that several functions have is in `written` under the
//! name that means the one it was made with (`f__rdb_of_17(a)`, `overloads`):
//! the types of the columns are at hand where it is declared, and not where a
//! row is written. A plain one is of the first function that was made with
//! its number of arguments ([`settled`]), whatever others came after it.
//!
//! # On disk
//!
//! In the record's one expression field ([`encode`]):
//!
//! ```text
//! <text with the calls put in> NUL 'W' <the client's text> NUL
//! ```
//!
//! Releases to 1.2.9 read the field to its first NUL and ignore the rest, so
//! they open the table and evaluate it as they always did. When both do not
//! fit, the client's text stands alone, followed by `NUL 'U'`: such a release
//! opens the table, and finds a function it does not know in the expression.
//! A record of theirs holds the first text only; the client's is worked out
//! from it for a JavaScript call ([`as_written`]), whose text carries the
//! function's name.

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::{Arc as StdArc, LazyLock, Mutex, Weak};

use dashmap::DashMap;
use rclite::Arc;

use super::functions::{self, Routine, RoutineKind};
use super::overloads;
use crate::core::database::Database;
use crate::core::js::CALL_FUNCTION;
use crate::core::mvcc::{TransactionManager, TxId};

/// How deep calls are put into one another, as `functions::inline_calls`.
const MAX_DEPTH: usize = 32;

/// How many resolved texts one load of the functions keeps.
const KEPT_TEXTS: usize = 4096;

// ---------------------------------------------------------------------------
// The functions, as a write finds them
// ---------------------------------------------------------------------------

/// A database's functions by name, and what the declarations resolved with
/// them so far read.
struct Known {
    routines: HashMap<String, Vec<Routine>>,
    /// The same functions as they were loaded, to tell a reload that changed
    /// nothing.
    loaded: Vec<Routine>,
    /// Each text resolved, and whether it runs a query (`table_defaults`).
    resolved: Mutex<HashMap<String, (StdArc<str>, bool)>>,
}

/// The committed functions of each database, by `Database::id`.
static KNOWN: LazyLock<DashMap<u64, StdArc<Known>>> = LazyLock::new(DashMap::new);

/// What a transaction that may have written functions sees, by database and
/// by the transaction's root: a function replaced in a block is the one its
/// next `INSERT` calls.
static OWN: LazyLock<DashMap<(u64, TxId), Own>> = LazyLock::new(DashMap::new);

/// One transaction's entry of [`OWN`], and how long it may be used: until a
/// function is written (`FunctionRegistry`'s count of that), or for as long
/// as the committed ones are.
struct Own {
    known: StdArc<Known>,
    generation: u64,
    read_at: u64,
}

/// Which database a statement's transactions are of, for a write that is
/// handed only the table.
static TRANSACTIONS: LazyLock<DashMap<u64, Weak<TransactionManager>>> = LazyLock::new(DashMap::new);

impl Known {
    /// The functions with their bodies in the engine's spelling, as a
    /// statement's are once put in (`rewrite_statement_text`): a declaration
    /// is resolved where no database is at hand to do it.
    fn of(database: &Database, loaded: Vec<Routine>) -> Known {
        let mut routines: HashMap<String, Vec<Routine>> = HashMap::new();
        for routine in loaded.iter().filter(|r| r.kind == RoutineKind::Function) {
            routines.entry(routine.name.clone()).or_default().push(functions::spelled_for_the_engine(database, routine));
        }
        Known { routines, loaded, resolved: Mutex::new(HashMap::new()) }
    }

    /// Whether these are `loaded`, as they would be read now. One that looks
    /// for the permanent relations first is spelled by those there are.
    fn is_of(&self, loaded: &[Routine]) -> bool {
        self.loaded == loaded && !loaded.iter().any(Routine::temporaries_last)
    }

    /// `text` with every call of these functions put in; `None` when it
    /// calls none of them.
    fn resolve(&self, text: &str) -> Result<Option<StdArc<str>>, String> {
        Ok(self.resolve_told(text)?.map(|(resolved, _)| resolved))
    }

    /// [`Self::resolve`], and whether what it came to runs a query.
    fn resolve_told(&self, text: &str) -> Result<Option<(StdArc<str>, bool)>, String> {
        if let Some(hit) = self.resolved.lock().unwrap_or_else(|e| e.into_inner()).get(text) {
            return Ok(Some(hit.clone()));
        }
        let Some(resolved) = put_in(&self.routines, text)? else { return Ok(None) };
        let queries = super::table_defaults::holds_a_query(&resolved);
        let resolved: StdArc<str> = StdArc::from(resolved);
        let mut kept = self.resolved.lock().unwrap_or_else(|e| e.into_inner());
        if kept.len() >= KEPT_TEXTS {
            kept.clear();
        }
        kept.insert(text.to_string(), (resolved.clone(), queries));
        Ok(Some((resolved, queries)))
    }
}

/// Whether `name`, its own or one of `overloads`', may mean one of `routines`.
fn holds(routines: &HashMap<String, Vec<Routine>>, name: &str) -> bool {
    routines.contains_key(name) || routines.contains_key(overloads::own_name(name))
}

/// The functions that `name` means, its own or one of `overloads`'.
fn named<'k>(routines: &'k HashMap<String, Vec<Routine>>, name: &str) -> Cow<'k, [Routine]> {
    if let Some(found) = routines.get(name) {
        return Cow::Borrowed(found.as_slice());
    }
    let Some(one) = overloads::one_of(name) else { return Cow::Owned(Vec::new()) };
    let mut found = routines.get(&one.name).cloned().unwrap_or_default();
    one.keep(name, &mut found);
    Cow::Owned(found)
}

/// Those `call` may be of; the error is of one that is gone.
fn meant_by<'k>(routines: &'k HashMap<String, Vec<Routine>>, call: &functions::Call) -> Result<Cow<'k, [Routine]>, String> {
    let found = named(routines, &call.name);
    if found.is_empty() {
        let (name, types) = overloads::signature_of(&call.name).unwrap_or_else(|| (call.name.clone(), Vec::new()));
        return Err(format!("function {name}({}) does not exist", types.join(", ")));
    }
    Ok(found)
}

/// `text`, a declaration's, with each plain call of a name that several of
/// `routines` have written as that of the one it was made with: the first
/// that was made with its number of arguments, or it would say another
/// ([`pinned`]). `None` where there is none.
fn settled(routines: &HashMap<String, Vec<Routine>>, text: &str) -> Option<String> {
    let several = |name: &str| routines.get(name).is_some_and(|found| found.len() > 1);
    let mut put: Vec<(std::ops::Range<usize>, String)> = Vec::new();
    for call in functions::outermost_or_nested_calls(text, &several) {
        let first = routines[&call.name].iter().find(|r| r.row.is_empty() && r.arg_types.len() == call.args.len());
        if let (Some(routine), Some(span)) = (first.filter(|r| !overloads::takes_any_type(r)), overloads::name_span(text, &call)) {
            put.push((span, identifier(&overloads::alone(routine))));
        }
    }
    (!put.is_empty()).then(|| crate::core::sql_scan::put_in(text, put))
}

/// `text`, a declaration's, with every call of `routines` put in, as deep as
/// they call each other; `None` when it calls none. Refused where a body
/// names a catalogue of the engine's, as a statement that calls it is: what
/// the declaration is worked out with is this text, which no other guard sees.
fn put_in(routines: &HashMap<String, Vec<Routine>>, text: &str) -> Result<Option<String>, String> {
    let put_in = put_in_named(routines, text).map_err(|e| overloads::uncoded(&e).into_owned())?;
    match put_in.as_deref().and_then(super::privileges::kept_expression_refusal) {
        Some((_, message)) => Err(message),
        None => Ok(put_in),
    }
}

fn put_in_named(routines: &HashMap<String, Vec<Routine>>, text: &str) -> Result<Option<String>, String> {
    let mut text = settled(routines, text).unwrap_or_else(|| text.to_string());
    let mut changed = false;
    // A body that calls another twice, that another twice, doubles at each
    // level: as `functions::inline_calls`, by what its functions say.
    let bodies = routines.values().flatten().map(|r| r.body.len()).fold(0usize, usize::saturating_add);
    let most = crate::core::stack_limit::most_text(text.len()).saturating_add(bodies.saturating_mul(16));
    for _ in 0..MAX_DEPTH {
        let calls = functions::outermost_calls(&text, &|name: &str| holds(routines, name));
        if calls.is_empty() {
            return Ok(changed.then_some(text));
        }
        // Each written out in full first, from the last: its defaults, and
        // its arguments by name.
        let mut full = false;
        for call in calls.iter().rev() {
            let of_the_name = meant_by(routines, call)?;
            let meant = overloads::of_a_declaration(call, &of_the_name).map_err(|(_, e)| e)?;
            let found = meant.as_ref().map_or(&*of_the_name, std::slice::from_ref);
            if let Some(next) = functions::completed(&text, call, found).map_err(|(_, e)| e)? {
                crate::core::stack_limit::fits_text(most, next.len()).map_err(|(_, e)| e)?;
                text = next;
                full = true;
            }
        }
        if full {
            changed = true;
            continue;
        }
        let mut put: Vec<(std::ops::Range<usize>, String)> = Vec::new();
        let names = super::call_scope::Text::new(&text);
        let mut written = text.len();
        for call in calls.iter().rev() {
            let of_the_name = meant_by(routines, call)?;
            let meant = overloads::of_a_declaration(call, &of_the_name).map_err(|(_, e)| e)?;
            let named = meant.as_ref().map_or(&*of_the_name, std::slice::from_ref);
            let routine = named.iter().find(|r| r.arg_types.len() == call.args.len()).or_else(|| named.first());
            let Some(routine) = routine else { continue };
            let value = functions::stored_call_text(&names, call, routine).map_err(|(_, e)| e)?;
            written = written.saturating_add(value.len());
            crate::core::stack_limit::fits_text(most, written).map_err(|(_, e)| e)?;
            put.push((call.span.clone(), value));
        }
        text = crate::core::sql_scan::put_in(&text, put);
        changed = true;
    }
    Err("stack depth limit exceeded: a function calls itself".to_string())
}

/// Takes the committed functions of `database`, just read.
pub(super) fn install(database: &Database, loaded: Vec<Routine>) {
    TRANSACTIONS.entry(database.id).or_insert_with(|| StdArc::downgrade(&database.transactions));
    // Read again every other second: what was resolved stays when nothing
    // was replaced.
    if KNOWN.get(&database.id).is_some_and(|known| known.is_of(&loaded)) {
        return;
    }
    KNOWN.insert(database.id, StdArc::new(Known::of(database, loaded)));
}

/// Takes the functions as the transaction of root `root` sees them, read at
/// `read_at` when `generation` writes of them had been counted.
pub(super) fn install_own(database: &Database, root: TxId, generation: u64, read_at: u64, loaded: Vec<Routine>) {
    TRANSACTIONS.entry(database.id).or_insert_with(|| StdArc::downgrade(&database.transactions));
    let key = (database.id, root);
    let same = OWN.get(&key).filter(|own| own.known.is_of(&loaded)).map(|own| own.known.clone());
    let known = same.unwrap_or_else(|| StdArc::new(Known::of(database, loaded)));
    OWN.insert(key, Own { known, generation, read_at });
}

/// Whether the functions kept for the transaction of root `root` are still
/// what it sees: none was written since they were read, less than `keep`
/// milliseconds ago.
pub(super) fn own_is_current(database: u64, root: TxId, generation: u64, now: u64, keep: u64) -> bool {
    OWN.get(&(database, root)).is_some_and(|own| own.generation == generation && now.saturating_sub(own.read_at) < keep)
}

/// Forgets what the transaction of root `root` saw: it has written no
/// function that still counts.
pub(super) fn forget_own_of(database: u64, root: impl Fn() -> TxId) {
    if !OWN.is_empty() {
        OWN.remove(&(database, root()));
    }
}

/// When the functions kept for the only transaction of `database` that has
/// some were read.
#[cfg(test)]
pub(crate) fn own_read_at(database: u64) -> Option<u64> {
    OWN.iter().find(|own| own.key().0 == database).map(|own| own.read_at)
}

/// Forgets what transactions of `database` saw, once none that wrote a
/// function is left.
pub(super) fn forget_own(database: u64) {
    OWN.retain(|(db, _), _| *db != database);
}

/// The functions a write of this task sees: `database`'s, or, when it is not
/// said, those of the database the running statement's transaction is of.
fn known(database: Option<u64>) -> Option<StdArc<Known>> {
    let root = |id: u64| {
        let transactions = TRANSACTIONS.get(&id).and_then(|t| t.upgrade())?;
        crate::core::mvcc::owner::family_for(&transactions)
    };
    let (id, root) = match database {
        Some(id) => (id, if OWN.is_empty() { None } else { root(id) }),
        None => {
            let ids: Vec<u64> = TRANSACTIONS.iter().map(|e| *e.key()).collect();
            let (id, root) = ids.into_iter().find_map(|id| root(id).map(|r| (id, r)))?;
            (id, Some(root))
        }
    };
    if let Some(own) = root.and_then(|root| OWN.get(&(id, root)).map(|own| own.known.clone())) {
        return Some(own);
    }
    KNOWN.get(&id).map(|k| k.clone())
}

/// A call in a declaration that asks more than its arguments: its function
/// reads a table, or names the session (`rql::asked`).
pub(crate) struct Asking {
    /// Where the call is written.
    pub(crate) span: std::ops::Range<usize>,
    pub(crate) args: Vec<String>,
    routine: Routine,
}

impl Asking {
    /// The call with `args` in place of its own.
    pub(crate) fn with(&self, args: &[String]) -> String {
        format!("{}({})", identifier(self.routine.called_as()), functions::argument_list(&self.routine, args))
    }

    /// This call of the constants `args`.
    pub(crate) fn with_constants(&self, args: &[String]) -> Asking {
        Asking { span: self.span.clone(), args: args.to_vec(), routine: self.routine.clone() }
    }

    /// `value` as the function returns it.
    pub(crate) fn returned(&self, value: &str) -> Result<String, String> {
        functions::cast_as(&self.routine, value, &self.routine.return_type).map_err(|(_, e)| e)
    }

    /// `value` as the parameter `at` takes it.
    pub(crate) fn passed(&self, at: usize, value: &str) -> Result<String, String> {
        match self.routine.arg_types.get(at) {
            Some(ty) => functions::cast_as(&self.routine, value, ty).map_err(|(_, e)| e),
            None => Ok(value.to_string()),
        }
    }

    pub(crate) fn is_strict(&self) -> bool {
        self.routine.strict
    }

    pub(crate) fn is_immutable(&self) -> bool {
        self.routine.volatility == 'i'
    }
}

/// The functions a declaration is read with.
pub(crate) struct Functions(StdArc<Known>);

impl Functions {
    /// Those the write of a row in `database` sees.
    pub(crate) fn of_a_write(database: u64) -> Option<Functions> {
        known(Some(database)).map(Functions)
    }

    /// Those `tx` sees, read now ([`declared`]).
    pub(crate) async fn as_seen(database: &Arc<Database>, tx: TxId) -> Result<Functions, String> {
        let tx = Some(tx).filter(|t| *t > crate::core::mvcc::transaction::FROZEN_TX);
        let loaded = Box::pin(crate::core::rql::statement_snapshot::apart(functions::load(database, None, tx))).await?;
        Ok(Functions(StdArc::new(Known::of(database, loaded))))
    }

    /// The calls in `text`, a client's, that ask more than their arguments,
    /// in the order they are written.
    pub(crate) fn asking(&self, text: &str) -> Result<Vec<Asking>, String> {
        let routines = &self.0.routines;
        let mut out = Vec::new();
        for call in functions::outermost_calls(text, &|name: &str| holds(routines, name)) {
            let written = &text[call.span.clone()];
            let Some(resolved) = put_in(routines, written)? else { continue };
            if !super::table_defaults::holds_a_query(&resolved) && !super::table_defaults::asks_the_session(&resolved) {
                continue;
            }
            // As the call it was made for, where several have the name.
            let of_the_name = meant_by(routines, &call)?;
            let plain = |r: &&Routine| r.row.is_empty() && r.arg_types.len() == call.args.len() && !overloads::takes_any_type(r);
            let settled_on = of_the_name.iter().filter(|_| of_the_name.len() > 1).find(plain).cloned().map(|routine| {
                let called = overloads::alone(&routine);
                Routine { called, ..routine }
            });
            let meant = match settled_on {
                Some(routine) => Some(routine),
                None => overloads::of_a_declaration(&call, &of_the_name).map_err(|(_, e)| e)?,
            };
            let named = meant.as_ref().map_or(&*of_the_name, std::slice::from_ref);
            // With what it leaves out, each of its arguments in its place.
            let own = functions::Call { span: 0..written.len(), ..call.clone() };
            let full = functions::completed(written, &own, named).map_err(|(_, e)| e)?;
            let full = full.and_then(|full| functions::outermost_calls(&full, &|name: &str| name == call.name).into_iter().next());
            let args = full.map_or(call.args, |full| full.args);
            let routine = named.iter().find(|r| r.arg_types.len() == args.len()).or_else(|| named.first());
            if let Some(routine) = routine {
                out.push(Asking { span: call.span, args, routine: routine.clone() });
            }
        }
        Ok(out)
    }

    /// `text` with its calls put in. Not kept: it is one row's.
    pub(crate) fn put_in(&self, text: &str) -> Result<String, String> {
        Ok(put_in(&self.0.routines, text)?.unwrap_or_else(|| text.to_string()))
    }
}

/// Whether a declaration of a table of `database` asks more than its row, by
/// its functions as they are now: one reads a table, or it names the session.
pub(crate) fn asks(database: u64, expression: &str, written: Option<&str>) -> bool {
    written.is_some()
        && (runs_a_query(database, expression, written)
            || current(Some(database), expression, written).is_ok_and(|text| super::table_defaults::asks_the_session(&text)))
}

/// The expression to evaluate for a declaration: its `written` text with the
/// functions as they are now put in, or `expression` for one that calls none,
/// and where the functions are not known.
///
/// The error is of a call that cannot be made (JavaScript is off here, a
/// function has other arguments now): the row is refused with it.
pub(crate) fn current<'a>(database: Option<u64>, expression: &'a str, written: Option<&str>) -> Result<Cow<'a, str>, String> {
    let Some(written) = written else { return Ok(Cow::Borrowed(expression)) };
    let Some(known) = known(database) else { return Ok(Cow::Borrowed(expression)) };
    Ok(match known.resolve(written)? {
        Some(resolved) => Cow::Owned(resolved.to_string()),
        None => Cow::Borrowed(expression),
    })
}

/// Whether the expression [`current`] gives for a declaration runs a query:
/// one of its functions reads a table. Worked out once for each text, with
/// it; only a function's body can, so one that calls none does not.
pub(crate) fn runs_a_query(database: u64, expression: &str, written: Option<&str>) -> bool {
    let Some(written) = written else { return false };
    match known(Some(database)).map(|known| known.resolve_told(written)) {
        Some(Ok(Some((_, queries)))) => queries,
        _ => super::table_defaults::holds_a_query(expression),
    }
}

/// Whether `written`, a client's text in a declaration, calls a function of
/// `database` that is `VOLATILE`; where its functions are not known, it may.
pub(crate) fn calls_volatile(database: u64, written: &str) -> bool {
    let Some(known) = known(Some(database)) else { return true };
    called_in(&known, written, |found| found.iter().any(|routine| routine.volatility == 'v'))
}

/// Whether `is` holds of the functions one of the calls in `written` may mean.
fn called_in(known: &Known, written: &str, is: impl Fn(&[Routine]) -> bool) -> bool {
    let told = settled(&known.routines, written);
    functions::outermost_or_nested_calls(told.as_deref().unwrap_or(written), &|name: &str| holds(&known.routines, name))
        .iter()
        .any(|call| is(&named(&known.routines, &call.name)))
}

/// `written`, a declaration as it is kept, with each call of a name several
/// functions have as that of the one it means.
pub(crate) fn as_meant(database: u64, written: &str) -> Cow<'_, str> {
    match known(Some(database)).and_then(|known| settled(&known.routines, written)) {
        Some(told) => Cow::Owned(told),
        None => Cow::Borrowed(written),
    }
}

/// Whether every function of `database` that `written` calls is `IMMUTABLE`;
/// where its functions are not known, one may not be.
pub(crate) fn calls_immutable_alone(database: u64, written: &str) -> bool {
    let Some(known) = known(Some(database)) else { return false };
    !called_in(&known, written, |found| found.iter().any(|routine| routine.volatility != 'i'))
}

/// [`current`] for a default or a check, in the session's zone. A bare
/// `timestamptz` constant the client wrote is UTC's (another zone's was kept
/// with its offset); one in a function's body is the session's, as the body
/// is read by whoever calls it. `is_instant` tells the `timestamptz` columns.
pub(crate) fn current_here<'a>(
    database: Option<u64>,
    expression: &'a str,
    written: Option<&str>,
    is_instant: &dyn Fn(&str) -> bool,
) -> Result<Cow<'a, str>, String> {
    use crate::core::sql_scan::literals_as_instants;
    let Some(client) = written.filter(|_| !crate::core::session_zone::current().is_utc()) else {
        return current(database, expression, written);
    };
    let (expression, client) = crate::core::session_zone::in_utc(|| {
        (literals_as_instants(expression, is_instant), literals_as_instants(client, is_instant))
    });
    let resolved = current(database, &expression, Some(&client))?;
    Ok(Cow::Owned(literals_as_instants(&resolved, is_instant).into_owned()))
}

/// What the arguments of a declaration's calls are of: the columns it may
/// read, each with its type; `None` for one whose type is not told.
pub(crate) struct Columns(Vec<(String, Option<String>)>);

impl Columns {
    /// A `DEFAULT` reads none.
    pub(crate) fn none() -> Columns {
        Columns(Vec::new())
    }

    pub(crate) fn of_a_table(schema: &crate::core::row::schema::TableSchema) -> Columns {
        Self::of(&schema.fields, &schema.checks)
    }

    fn of(fields: &[crate::core::row::schema::SchemaField], checks: &[super::check::CheckConstraint]) -> Columns {
        use super::type_modifier::{TextTypmod, catalogue_type_of};
        use crate::core::db_type::DbType;
        // An enum's and a domain's column is known by its check.
        let of_the_user = |column: &str| {
            checks.iter().filter(|c| !c.is_deleted).find_map(|check| {
                if let Some((ty, of)) = super::user_types::constraint_parts(&check.name, &check.expression) {
                    return of.eq_ignore_ascii_case(column).then_some(ty);
                }
                let (domain, of) = check.name.strip_prefix(super::domains::CONSTRAINT_PREFIX)?.split_once("__")?;
                let (own, more) = (of.get(..column.len())?, &of[column.len()..]);
                (own.eq_ignore_ascii_case(column) && (more.is_empty() || more.starts_with("__"))).then(|| domain.to_string())
            })
        };
        let of_the_engine = |field: &crate::core::row::schema::SchemaField| {
            let oid = match (field.text_typmod(), field.declared_type()) {
                _ if let Some(oid) = catalogue_type_of(field) => oid,
                (Some(TextTypmod::Varchar(_)), _) => 1043,
                (Some(TextTypmod::Bpchar(_)), _) => 1042,
                (_, DbType::ARRAY) => return None,
                (_, ty) => ty.pg_oid(),
            };
            super::catalog_model::format_type(i64::from(oid), None)
        };
        let typed = |field: &crate::core::row::schema::SchemaField| {
            let array = matches!(field.db_type, DbType::ARRAY | DbType::ARRAYOF(_));
            let own = of_the_user(&field.name).map(|ty| {
                let ty = identifier(&ty);
                if array { format!("{ty}[]") } else { ty }
            });
            (field.name.clone(), own.or_else(|| of_the_engine(field)))
        };
        Columns(fields.iter().filter(|f| !f.is_deleted).map(typed).collect())
    }
}

/// `text`, a client's expression in a declaration over `columns`, with each
/// call its arguments' types tell written as the call of the function it
/// means; `None` where there is none.
async fn pinned(
    database: &Arc<Database>,
    routines: &HashMap<String, Vec<Routine>>,
    text: &str,
    columns: &Columns,
    tx: Option<TxId>,
) -> Result<Option<String>, String> {
    use crate::core::rql::views::quote_ident;
    let told = |name: &str| routines.get(name).is_some_and(|found| overloads::told_by_type(found));
    if functions::outermost_or_nested_calls(text, &told).is_empty() {
        return Ok(None);
    }
    let mut list: Vec<String> = Vec::with_capacity(columns.0.len());
    for (name, ty) in &columns.0 {
        match ty {
            Some(ty) => list.push(format!("CAST(NULL AS {ty}) AS {}", quote_ident(name))),
            None if crate::core::sql_scan::contains_ignore_ascii_case(text, name.as_bytes()) => {
                return Err(format!("0A000: a call told by the type of the column \"{name}\", an array of no known type, is not supported"));
            }
            None => {}
        }
    }
    // (In parentheses, or a call that is all of it is given a name.)
    const HEAD: &str = "SELECT (";
    let tail = match list.is_empty() {
        true => ")".to_string(),
        false => format!(") FROM (SELECT {}) AS \"__rdb_declared\"", list.join(", ")),
    };
    let query = format!("{HEAD}{text}{tail}");
    let read = Box::pin(crate::core::rql::statement_snapshot::apart(functions::named_calls(database, &query, tx)));
    let told = read.await.map_err(|(code, e)| format!("{code}: {}", overloads::uncoded(&e)))?;
    let told = told.as_deref().and_then(|t| t.strip_prefix(HEAD)?.strip_suffix(tail.as_str()));
    Ok(told.filter(|t| *t != text).map(str::to_string))
}

/// `text`, a client's expression in a declaration over `columns`, as it is
/// kept and with its calls put in; `None` when it calls no function of
/// `database`. The functions are read as `tx` sees them, not taken from what
/// is kept: a peer that runs the statement may have been sent the function a
/// moment ago.
pub(crate) async fn declared(database: &Arc<Database>, text: &str, columns: &Columns, tx: TxId) -> Result<Option<(String, String)>, String> {
    if !database.has_table(functions::FUNCTION_TABLE) || !text.contains('(') {
        return Ok(None);
    }
    let tx = Some(tx).filter(|t| *t > crate::core::mvcc::transaction::FROZEN_TX);
    let loaded = Box::pin(crate::core::rql::statement_snapshot::apart(functions::load(database, None, tx))).await?;
    // What the write of the next row will ask.
    if !loaded.iter().any(|r| crate::core::sql_scan::contains_ignore_ascii_case(text, r.name.as_bytes())) {
        return Ok(None);
    }
    let known = Known::of(database, loaded);
    let kept = pinned(database, &known.routines, text, columns, tx).await?.unwrap_or_else(|| text.to_string());
    let resolved = put_in(&known.routines, &kept)?;
    database.may_keep_calls(&kept)?;
    Ok(resolved.map(|resolved| (kept, resolved)))
}

/// [`declared`], as the two fields of a record: the expression to evaluate,
/// and the client's text when that is another.
pub(crate) async fn declare(
    database: &Arc<Database>,
    expression: &mut String,
    written: &mut Option<String>,
    columns: &Columns,
    tx: TxId,
) -> Result<(), String> {
    let text = written.clone().unwrap_or_else(|| expression.clone());
    if let Some((kept, resolved)) = declared(database, &text, columns, tx).await? {
        *written = Some(kept);
        *expression = resolved;
    }
    Ok(())
}

/// [`declare`] for a `DEFAULT`, whose text is kept as its client's too where
/// it asks the session (`table_defaults`).
pub(crate) async fn declare_default(
    database: &Arc<Database>,
    expression: &mut String,
    written: &mut Option<String>,
    db_type: Option<&crate::core::db_type::DbType>,
    tx: TxId,
) -> Result<(), String> {
    // `'t'::regclass`, kept as the oid (`reg_columns`).
    if db_type.is_some_and(|ty| super::reg_columns::is_kept(expression, ty))
        && let Some((literal, ty)) = super::reg_columns::constant(expression)
    {
        let (oid, shown) = super::reg_columns::named_constant(database, literal, ty, tx).await?;
        *expression = oid;
        *written = Some(shown);
        return Ok(());
    }
    declare(database, expression, written, &Columns::none(), tx).await?;
    super::table_defaults::mark(expression, written);
    Ok(())
}

/// [`declare`] for a `CHECK`, whose text is kept as its client's too where it
/// names the session.
pub(crate) async fn declare_check(
    database: &Arc<Database>,
    expression: &mut String,
    written: &mut Option<String>,
    columns: &Columns,
    tx: TxId,
) -> Result<(), String> {
    declare(database, expression, written, columns, tx).await?;
    super::table_defaults::mark(expression, written);
    super::asked::note(written);
    Ok(())
}

/// [`declare`] for every declaration of a `CREATE TABLE`.
pub(crate) async fn declare_table(database: &Arc<Database>, table: &mut crate::core::rql::lexer_ct::CreateTable, tx: TxId) -> Result<(), String> {
    for d in table.defaults.iter_mut().filter(|d| d.identity.is_none()) {
        let db_type = table.columns.iter().find(|c| c.name.eq_ignore_ascii_case(&d.column)).map(|c| &c.data_type);
        declare_default(database, &mut d.expression, &mut d.written, db_type, tx).await?;
    }
    if table.generated.is_empty() && table.checks.is_empty() {
        return Ok(());
    }
    let columns = Columns::of(&crate::core::rql::executor::declared_fields(table), &table.checks);
    for g in table.generated.iter_mut() {
        declare(database, &mut g.expression, &mut g.written, &columns, tx).await?;
        super::asked::note(&g.written);
    }
    for c in table.checks.iter_mut() {
        declare_check(database, &mut c.expression, &mut c.written, &columns, tx).await?;
    }
    Ok(())
}

/// What a client is shown of a declaration.
pub(crate) fn shown<'a>(expression: &'a str, written: Option<&'a str>) -> Cow<'a, str> {
    match written {
        Some(written) => overloads::uncoded(written),
        None => as_written(expression),
    }
}

/// `text`, a declaration as it is kept, with the function of several that
/// each plain call means named ([`settled`]); as it is where there is none.
pub(crate) fn as_kept(database: u64, text: &str) -> String {
    known(Some(database)).and_then(|known| settled(&known.routines, text)).unwrap_or_else(|| text.to_string())
}

/// The calls in `text` that mean one function of several, by the names they
/// are kept under.
pub(crate) fn one_of_several(text: &str) -> Vec<String> {
    functions::outermost_or_nested_calls(text, &|name: &str| name.contains(overloads::OF)).into_iter().map(|call| call.name).collect()
}

/// `text` without the casts in its calls of one function of several that are
/// to the parameter's own type (`f__rdb_of_14(a::bigint)`): what is given is
/// that already.
pub(crate) fn without_given_casts(text: &str) -> String {
    let one = |name: &str| name.contains(overloads::OF);
    let mut now = text.to_string();
    // From the last: those before it stay where they are.
    let mut left = functions::outermost_or_nested_calls(&now, &one).len();
    while left > 0 {
        left -= 1;
        let Some(call) = functions::outermost_or_nested_calls(&now, &one).into_iter().nth(left) else { break };
        let (Some((_, types)), Some(name)) = (overloads::signature_of(&call.name), overloads::name_span(&now, &call)) else { continue };
        if call.variadic || types.len() != call.args.len() {
            continue;
        }
        let args: Vec<&str> = call.args.iter().zip(&types).map(|(arg, ty)| cast_to(arg, ty).unwrap_or(arg.trim())).collect();
        let written = format!("{}({})", &now[name], args.join(", "));
        now.replace_range(call.span.clone(), &written);
    }
    now
}

/// What `arg` casts to `ty`, where that is all it is.
fn cast_to<'a>(arg: &'a str, ty: &str) -> Option<&'a str> {
    let arg = arg.trim();
    let is_ty = |given: &str| overloads::printed(&[given.trim().to_string()]).first().is_some_and(|given| given == ty);
    if arg.get(..5).is_some_and(|word| word.eq_ignore_ascii_case("CAST(")) && crate::core::sql_scan::matching_close(arg, 4) == Some(arg.len() - 1) {
        let inner = &arg[5..arg.len() - 1];
        let at = crate::core::rql::join::find_keyword(inner, "AS", 0)?;
        return is_ty(&inner[at + 2..]).then(|| inner[..at].trim());
    }
    let (value, given) = arg.rsplit_once("::")?;
    let plain = !value.is_empty() && value.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'.' || b == b'"');
    (plain && is_ty(given)).then_some(value)
}

/// Whether `text`, a declaration as it is kept, calls `routine`, one of
/// `beside`, the routines of its name: a call that has the types of one is of
/// that, and any other of the first made with its number of arguments
/// ([`settled`]).
pub(crate) fn calls(text: &str, routine: &Routine, beside: &[Routine]) -> bool {
    if !crate::core::sql_scan::contains_ignore_ascii_case(text, routine.name.as_bytes()) {
        return false;
    }
    let types = overloads::printed(&routine.arg_types);
    let of_the_name = |name: &str| overloads::own_name(name) == routine.name;
    let alone = beside.iter().filter(|r| r.kind == routine.kind).count() <= 1;
    let first = |n: usize| beside.iter().find(|r| r.kind == routine.kind && r.row.is_empty() && r.arg_types.len() == n);
    functions::outermost_or_nested_calls(text, &of_the_name).iter().any(|call| match overloads::signature_of(&call.name) {
        Some((_, of)) => of == types,
        None => alone || first(call.args.len()).map_or_else(|| routine.takes(call.args.len()), |r| r.same_types(routine)),
    })
}

/// A declaration of a table that calls a function, by the names it is
/// dropped by.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum User {
    Default { table: String, column: String },
    Generated { table: String, column: String },
    Check { table: String, name: String },
    /// Over an expression, or with a predicate.
    Index { table: String, name: String },
    /// The hidden column of an expression whose index is dropped: no client's.
    Unused { table: String, column: String },
}

impl User {
    /// As PostgreSQL names such a dependant.
    pub(crate) fn told(&self) -> String {
        use super::catalog_views::pg_ident;
        let shown = |table: &str| {
            let real = super::temp_views::as_shown(table);
            pg_ident(real.as_deref().unwrap_or(table))
        };
        match self {
            User::Default { table, column } => format!("default value for column {} of table {}", pg_ident(column), shown(table)),
            User::Generated { table, column } | User::Unused { table, column } => {
                format!("column {} of table {}", pg_ident(column), shown(table))
            }
            User::Check { table, name } => format!("constraint {} on table {}", pg_ident(name), shown(table)),
            User::Index { name, .. } => format!("index {}", shown(name)),
        }
    }

    pub(crate) fn table(&self) -> &str {
        match self {
            User::Default { table, .. }
            | User::Generated { table, .. }
            | User::Check { table, .. }
            | User::Index { table, .. }
            | User::Unused { table, .. } => table,
        }
    }
}

/// The declarations of the tables of `database` that call `routine`, one of
/// `beside`, the routines of its name ([`calls`]). `going` are the tables the
/// running block has dropped.
pub(crate) fn users_of(database: &Database, routine: &Routine, beside: &[Routine], going: &[String]) -> Vec<User> {
    users(database, &|text: &str| calls(text, routine, beside), going)
}

/// The declarations of the tables of `database` whose text, as it is kept, is
/// one that `calls` holds of.
pub(crate) fn users(database: &Database, calls: &dyn Fn(&str) -> bool, going: &[String]) -> Vec<User> {
    let mut found: Vec<User> = Vec::new();
    database.each_schema(|table, schema| {
        if going.iter().any(|t| t.eq_ignore_ascii_case(table)) {
            return;
        }
        let calls = |expression: &str, written: &Option<String>| match written {
            Some(written) => calls(written),
            None => calls(&as_written(expression)),
        };
        let table = || table.to_string();
        for d in schema.defaults.iter().filter(|d| !d.is_deleted && calls(&d.expression, &d.written)) {
            found.push(User::Default { table: table(), column: d.column.clone() });
        }
        let mut indexes: Vec<String> = Vec::new();
        for g in schema.generated.iter().filter(|g| !g.is_deleted && calls(&g.expression, &g.written)) {
            let before = indexes.len();
            let of_an_index = crate::core::rql::expression_key::is_column(&g.column);
            if of_an_index {
                let of_it = |k: &&crate::core::rql::unique_key::UniqueKey| {
                    !k.is_deleted && k.columns.iter().any(|c| c.eq_ignore_ascii_case(&g.column))
                };
                indexes.extend(schema.unique_keys.iter().filter(of_it).map(|k| k.name.clone()));
                if let Some(field) = schema.fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(&g.column)) {
                    let kept = schema.secondary_indexes.iter().filter(|i| !i.is_deleted && i.columns.iter().any(|w| u64::from(*w) == field.write_order));
                    indexes.extend(kept.map(|i| i.name.clone()));
                }
            }
            if indexes.len() == before {
                let (table, column) = (table(), g.column.clone());
                found.push(if of_an_index { User::Unused { table, column } } else { User::Generated { table, column } });
            }
        }
        for k in schema.unique_keys.iter().filter(|k| !k.is_deleted) {
            if k.predicate.as_ref().is_some_and(|p| calls(p, &None)) {
                indexes.push(k.name.clone());
            }
        }
        indexes.sort();
        indexes.dedup();
        found.extend(indexes.into_iter().map(|name| User::Index { table: table(), name }));
        for c in schema.checks.iter().filter(|c| !c.is_deleted && calls(&c.expression, &c.written)) {
            found.push(User::Check { table: table(), name: c.name.clone() });
        }
    });
    found
}

// ---------------------------------------------------------------------------
// The record
// ---------------------------------------------------------------------------

/// Before the client's text, one past the NUL of the text with the calls put
/// in. Not a byte an identity column's kind is kept as in the same place
/// (`column_default::IdentityKind`), whose expression calls no function.
const WRITTEN: u8 = b'W';
/// One past the NUL of the client's text, standing alone.
const ALONE: u8 = b'U';

/// The bytes an expression's field of `width` bytes holds.
pub(super) fn encode(expression: &str, written: Option<&str>, width: usize) -> Vec<u8> {
    let mut out = vec![0u8; width];
    let mut put = |at: usize, text: &str| {
        // As before, cut rather than overrun; what stages a record has
        // refused a longer text by then ([`stored_len`]).
        let n = text.len().min((width - 1).saturating_sub(at));
        out[at..at + n].copy_from_slice(&text.as_bytes()[..n]);
        at + n
    };
    match written {
        Some(written) if expression != written && expression.len() + 2 + written.len() < width => {
            let end = put(0, expression);
            put(end + 2, written);
            out[end + 1] = WRITTEN;
        }
        Some(written) => {
            let end = put(0, written);
            if end + 1 < width {
                out[end + 1] = ALONE;
            }
        }
        None => {
            put(0, expression);
        }
    }
    out
}

/// How many bytes the shorter form of [`encode`] needs: what a declaration's
/// length is judged by.
pub(super) fn stored_len(expression: &str, written: Option<&str>) -> usize {
    written.unwrap_or(expression).len()
}

/// The expression and the client's text of a field written by [`encode`], or
/// by a release from before it.
pub(super) fn decode(field: &[u8]) -> Result<(String, Option<String>), std::str::Utf8Error> {
    let end = |from: usize| field[from..].iter().position(|&b| b == 0).map_or((field.len() - 1).max(from), |n| from + n);
    let first = end(0);
    let expression = std::str::from_utf8(&field[..first])?.to_string();
    let written = match field.get(first + 1) {
        Some(&WRITTEN) => Some(std::str::from_utf8(&field[first + 2..end(first + 2)])?.to_string()),
        Some(&ALONE) => Some(expression.clone()),
        _ => match as_written(&expression) {
            Cow::Owned(written) => Some(written),
            Cow::Borrowed(_) => None,
        },
    };
    if let Some(written) = &written {
        super::reg_columns::note_default(written);
    }
    // Only a declaration wrote what is stored: its functions run as they
    // are in it where the present ones are not known, also after a restart.
    register(&expression);
    Ok((expression, written))
}

/// Lets the JavaScript in a stored expression run (`core::js::register`).
fn register(expression: &str) {
    if !expression.contains(CALL_FUNCTION) {
        return;
    }
    for call in functions::outermost_or_nested_calls(expression, &|n: &str| n == CALL_FUNCTION) {
        if let Some(source) = call.args.get(1).and_then(|a| quoted(a)) {
            crate::core::js::register(source);
        }
    }
}

// ---------------------------------------------------------------------------
// The internal call, read back
// ---------------------------------------------------------------------------

/// `text` with each internal call of a JavaScript function
/// (`functions::js_call_text`) as the call it was made of: `f(a)` for
/// `CAST((__rdb_js('…', '<hex>', CAST((a) AS int))) AS int)`. One that does
/// not read is left as it stands.
pub(crate) fn as_written(text: &str) -> Cow<'_, str> {
    if !text.contains(CALL_FUNCTION) {
        return Cow::Borrowed(text);
    }
    let mut out = text.to_string();
    let mut changed = false;
    for call in functions::outermost_calls(text, &|n: &str| n == CALL_FUNCTION).iter().rev() {
        let Some(name) = call.args.get(1).and_then(|a| quoted(a)).and_then(function_name) else { continue };
        let args: Vec<String> = call.args[2..].iter().map(|a| as_written(without_cast(a)).into_owned()).collect();
        let span = whole_call(text, &call.span);
        out.replace_range(span, &format!("{}({})", identifier(&name), args.join(", ")));
        changed = true;
    }
    if changed { Cow::Owned(out) } else { Cow::Borrowed(text) }
}

/// The text of a plain quoted literal.
pub(super) fn quoted(argument: &str) -> Option<&str> {
    let inner = argument.trim().strip_prefix('\'')?.strip_suffix('\'')?;
    (!inner.contains('\'')).then_some(inner)
}

/// The function's name in the source an internal call carries
/// (`core::js::encode_source`): hex of `name`, a line end, and the rest.
fn function_name(source: &str) -> Option<String> {
    let mut name = Vec::new();
    for pair in source.as_bytes().chunks(2) {
        let digit = |b: u8| (b as char).to_digit(16).map(|d| d as u8);
        let byte = digit(*pair.first()?)? * 16 + digit(*pair.get(1)?)?;
        if byte == b'\n' {
            return String::from_utf8(name).ok().filter(|n| !n.is_empty());
        }
        name.push(byte);
    }
    None
}

/// `name` as a statement writes it: quoted only when it has to be.
pub(super) fn identifier(name: &str) -> String {
    let plain = name.bytes().enumerate().all(|(i, b)| b.is_ascii_lowercase() || b == b'_' || (i > 0 && b.is_ascii_digit()));
    if plain { name.to_string() } else { crate::core::rql::views::quote_ident(name) }
}

/// The argument in `CAST((<argument>) AS <type>)`, as it was written.
fn without_cast(argument: &str) -> &str {
    let text = argument.trim();
    let inner = || {
        let rest = text.get(..4).filter(|w| w.eq_ignore_ascii_case("CAST")).map(|_| &text[4..])?;
        let open = text.len() - rest.trim_start().len();
        if text.as_bytes().get(open) != Some(&b'(') || crate::core::sql_scan::matching_close(text, open)? != text.len() - 1 {
            return None;
        }
        let from = open + 1 + (text[open + 1..].len() - text[open + 1..].trim_start().len());
        if text.as_bytes().get(from) != Some(&b'(') {
            return None;
        }
        let close = crate::core::sql_scan::matching_close(text, from)?;
        crate::core::sql_scan::starts_with_keyword(text[close + 1..].trim_start(), "AS").then(|| text[from + 1..close].trim())
    };
    inner().unwrap_or(text)
}

/// The span of an internal call at `span` with what is written around it:
/// the cast to the function's type, or a `void` function's NULL.
fn whole_call(text: &str, span: &std::ops::Range<usize>) -> std::ops::Range<usize> {
    let bytes = text.as_bytes();
    // The `(` before `at`, blanks skipped.
    let open_before = |at: usize| {
        let head = text[..at].trim_end();
        head.ends_with('(').then(|| head.len() - 1)
    };
    let after = |at: usize| at + (text[at..].len() - text[at..].trim_start().len());
    // `(CASE WHEN (call) IS NULL THEN CAST(NULL AS text) END)`.
    let nothing = || {
        const END: &str = ") IS NULL THEN CAST(NULL AS text) END)";
        let head = text[..open_before(span.start)?].trim_end();
        let from = head.len().checked_sub("(CASE WHEN".len())?;
        let close = after(span.end);
        (head.get(from..)?.eq_ignore_ascii_case("(CASE WHEN") && text.get(close..close + END.len())?.eq_ignore_ascii_case(END))
            .then_some(from..close + END.len())
    };
    let around = || {
        let inner = open_before(span.start)?;
        let outer = open_before(inner)?;
        let inner_close = after(span.end);
        if bytes.get(inner_close) != Some(&b')') {
            return None;
        }
        let outer_close = crate::core::sql_scan::matching_close(text, outer)?;
        let between = text.get(inner_close + 1..outer_close)?.trim();
        if between.eq_ignore_ascii_case("IS NULL AND NULL") {
            return Some(outer..outer_close + 1);
        }
        let head = text[..outer].trim_end();
        let cast = head.len().checked_sub(4).filter(|at| head.get(*at..).is_some_and(|w| w.eq_ignore_ascii_case("CAST")))?;
        let whole_word = cast == 0 || !crate::core::sql_scan::is_identifier_byte(bytes[cast - 1]);
        (whole_word && crate::core::sql_scan::starts_with_keyword(between, "AS")).then_some(cast..outer_close + 1)
    };
    nothing().or_else(around).unwrap_or_else(|| span.clone())
}

/// A statement as its client sent it, before its calls are put in.
///
/// The internal call of a JavaScript function is written by the rewrite
/// only. Written by hand it named its function by the source, so no EXECUTE
/// was asked, a dropped function still ran, and so did another database's:
/// it is refused (42883). A declaration that holds one is a dump of a
/// release that kept it in the table; it is read as the call it was made of,
/// by the function's name, and goes on as if that had been written.
///
/// The other `__rdb_` functions compute a value of their arguments, and the
/// front ends and dumps write them: they run no code of anyone's, and stay.
pub(crate) fn client_text(sql: &str) -> Result<Cow<'_, str>, functions::Refusal> {
    // (All three start alike: what most statements pay.)
    if !crate::core::sql_scan::contains_ignore_ascii_case(sql, b"__rdb_") {
        return Ok(Cow::Borrowed(sql));
    }
    let head = crate::core::sql_scan::after_leading_comments(sql).trim_start();
    let declares = ["CREATE", "ALTER"].iter().any(|verb| crate::core::sql_scan::starts_with_keyword(head, verb));
    let text = if declares { as_written(sql) } else { Cow::Borrowed(sql) };
    match body_refusal(&text) {
        Some(refusal) => Err(refusal),
        None => Ok(text),
    }
}

fn names_internal(text: &str, name: &str) -> bool {
    crate::core::sql_scan::contains_ignore_ascii_case(text, name.as_bytes())
        && crate::core::rql::lock_set::named_words(text).iter().any(|w| !w.qualifier && w.name.eq_ignore_ascii_case(name))
}

/// The refusal of a client's text that names the internal call: a statement,
/// or the body of a function or `DO` block that is run as SQL.
pub(crate) fn body_refusal(text: &str) -> Option<functions::Refusal> {
    if let Some(name) = super::asked::INTERNAL.iter().find(|name| names_internal(text, name)) {
        return Some(("42883", format!("{name} is internal: call the function by its name")));
    }
    names_internal(text, CALL_FUNCTION)
        .then(|| ("42883", format!("{CALL_FUNCTION} is internal: call a JavaScript function by its name")))
}

/// Whether `sql` declares what a table keeps and holds no query of its own
/// to run: its calls are left as written, for the table to store. A
/// `CREATE TABLE … AS` and an `ALTER … USING` run what they call.
pub(crate) fn is_declaration(sql: &str) -> bool {
    use crate::core::sql_scan::starts_with_keyword;
    let sql = crate::core::sql_scan::after_leading_comments(sql).trim_start();
    // Asked of every statement: most are read no further.
    if !starts_with_keyword(sql, "CREATE") && !starts_with_keyword(sql, "ALTER") {
        return false;
    }
    let words: Vec<String> = sql.split_whitespace().take(6).map(str::to_ascii_uppercase).collect();
    let word = |i: usize| words.get(i).map(String::as_str).unwrap_or_default();
    if starts_with_keyword(sql, "ALTER") {
        return word(1) == "TABLE" && crate::core::rql::join::find_keyword(sql, "USING", 0).is_none();
    }
    let index = word(1) == "INDEX" || (word(1) == "UNIQUE" && word(2) == "INDEX");
    if index {
        // The predicate of an index the engine builds is kept as it is
        // evaluated (`unique_key`): a unique one's.
        return word(1) == "INDEX" || crate::core::rql::join::find_keyword(sql, "WHERE", 0).is_none();
    }
    let table = words.iter().skip(1).take(5).find(|w| {
        !matches!(w.as_str(), "TEMP" | "TEMPORARY" | "GLOBAL" | "LOCAL" | "UNLOGGED" | "ANALYTICS" | "LEDGER")
    });
    table.is_some_and(|w| w.as_str() == "TABLE") && crate::core::rql::ctas::parse(sql).is_none()
}

/// What in the declaration `sql` ([`is_declaration`]) calls the function
/// `name`, for an error to say: `column "v"`, `constraint "c"`.
pub(crate) fn place_of_call(sql: &str, name: &str) -> String {
    use crate::core::sql_scan::{after_leading_comments, matching_close, starts_with_keyword};
    /// Past `words`, each of which may stand there or not.
    fn past<'a>(mut text: &'a str, words: &[&str]) -> &'a str {
        for word in words {
            text = crate::core::sql_scan::after_leading_comments(text);
            if crate::core::sql_scan::starts_with_keyword(text, word) {
                text = &text[word.len()..];
            }
        }
        crate::core::sql_scan::after_leading_comments(text)
    }
    /// The name `text` starts with, quotes and all, and what follows it.
    fn first_name(text: &str) -> (&str, &str) {
        let bytes = text.as_bytes();
        let mut i = 0;
        while i < bytes.len() && !bytes[i].is_ascii_whitespace() && bytes[i] != b'(' {
            i = if bytes[i] == b'"' { crate::core::sql_scan::quoted_end(bytes, i, b'"') } else { i + 1 };
        }
        text.split_at(i.min(bytes.len()))
    }
    let named = |name: &str| if name.starts_with('"') { name.to_string() } else { format!("\"{}\"", name.to_ascii_lowercase()) };
    let sql = after_leading_comments(sql);
    let altered = starts_with_keyword(sql, "ALTER");
    let items = if altered {
        let (_, actions) = first_name(past(sql, &["ALTER", "TABLE", "IF", "EXISTS", "ONLY"]));
        super::lexer_ct::split_definitions(actions)
    } else if crate::core::rql::join::find_keyword(sql, "INDEX", 0).is_some() {
        return "the index".to_string();
    } else {
        let body = sql.find('(').and_then(|open| matching_close(sql, open).map(|close| &sql[open + 1..close]));
        super::lexer_ct::split_definitions(body.unwrap_or_default())
    };
    let calling = items.iter().find(|item| !functions::outermost_or_nested_calls(item, &|n: &str| n == name).is_empty());
    let Some(item) = calling else {
        return "a DEFAULT, a CHECK or a generated column".to_string();
    };
    let item = if altered { past(item, &["ADD", "ALTER", "COLUMN", "IF", "NOT", "EXISTS"]) } else { after_leading_comments(item) };
    if starts_with_keyword(item, "CONSTRAINT") {
        return format!("constraint {}", named(first_name(past(item, &["CONSTRAINT"])).0));
    }
    if starts_with_keyword(item, "CHECK") {
        return "a CHECK".to_string();
    }
    format!("column {}", named(first_name(item).0))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cast_to_the_parameters_own_type_is_nothing() {
        // (0x14: bigint, 0x17: integer.)
        for (text, plain) in [
            ("f__rdb_of_14(a::bigint) + a", "f__rdb_of_14(a) + a"),
            ("f__rdb_of_14(CAST(a AS bigint))", "f__rdb_of_14(a)"),
            ("f__rdb_of_17(a::bigint)", "f__rdb_of_17(a::bigint)"),
            ("f__rdb_of_14(a+1::bigint)", "f__rdb_of_14(a+1::bigint)"),
            ("f(a::bigint)", "f(a::bigint)"),
        ] {
            assert_eq!(without_given_casts(text), plain);
        }
    }

    #[test]
    fn what_of_a_declaration_makes_a_call() {
        let place = |sql: &str| place_of_call(sql, "f");
        assert_eq!(place("CREATE TABLE t (id int PRIMARY KEY, v int DEFAULT f())"), "column \"v\"");
        assert_eq!(place("CREATE TABLE \"T\" (\"The V\" int GENERATED ALWAYS AS (g(f(1))) STORED)"), "column \"The V\"");
        assert_eq!(place("CREATE TABLE t (v int, CONSTRAINT Odd CHECK (f(v) = 1))"), "constraint \"odd\"");
        assert_eq!(place("CREATE TABLE t (v int, CHECK (f(v) = 1))"), "a CHECK");
        assert_eq!(place("ALTER TABLE IF EXISTS ONLY public.t ADD COLUMN IF NOT EXISTS w int DEFAULT f()"), "column \"w\"");
        assert_eq!(place("ALTER TABLE t ADD x int, ALTER COLUMN v SET DEFAULT f()"), "column \"v\"");
        assert_eq!(place("CREATE UNIQUE INDEX i ON t (f(v))"), "the index");
        // Called by a function the declaration calls.
        assert_eq!(place("CREATE TABLE t (v int DEFAULT g())"), "a DEFAULT, a CHECK or a generated column");
    }

    fn hex(source: &str) -> String {
        source.bytes().map(|b| format!("{b:02x}")).collect()
    }

    fn sql_function(name: &str, arg: &str, body: &str) -> Routine {
        Routine {
            name: name.to_string(),
            kind: RoutineKind::Function,
            arg_names: vec![arg.to_string()],
            arg_modes: String::new(),
            arg_defaults: Vec::new(),
            variadic: false,
            declared: Vec::new(),
            arg_types: vec!["int".to_string()],
            return_type: "int".to_string(),
            returns_set: false,
            language: "sql".to_string(),
            body: body.to_string(),
            around: Default::default(),
            called: String::new(),
            row: String::new(),
            several: false,
            strict: false,
            volatility: 'v',
            types: StdArc::default(),
            settings: Vec::new(),
            planning: Default::default(),
        }
    }

    #[test]
    fn an_internal_call_reads_back_as_the_call_it_was() {
        let f = hex("j_dbl\nx\nreturn x * 2");
        let g = hex("Odd Name\na,b\nreturn a");
        let one = format!("CAST((__rdb_js('ii:-', '{f}', CAST((b) AS int))) AS int)");
        assert_eq!(as_written(&one), "j_dbl(b)");
        assert_eq!(as_written(&format!("({one}) > 0 AND b < 9")), "(j_dbl(b)) > 0 AND b < 9");
        // One inside another's arguments, and a name that needs quotes.
        let nested = format!("CAST((__rdb_js('tit:-', '{g}', CAST(({one}) AS int), CAST(('x, )') AS text))) AS text)");
        assert_eq!(as_written(&nested), "\"Odd Name\"(j_dbl(b), 'x, )')");
        // A void function, no arguments, and the client's own cast around it.
        assert_eq!(as_written(&format!("((__rdb_js('v:-', '{f}')) IS NULL AND NULL)")), "j_dbl()");
        assert_eq!(as_written(&format!("(CASE WHEN (__rdb_js('v:-', '{f}')) IS NULL THEN CAST(NULL AS text) END)")), "j_dbl()");
        assert_eq!(as_written(&format!("CAST({one} AS numeric)")), "CAST(j_dbl(b) AS numeric)");
        // Nothing else is touched, a literal that names it included.
        assert!(matches!(as_written("lower(name)"), Cow::Borrowed(_)));
        assert_eq!(as_written("a <> '__rdb_js(1, 2)'"), "a <> '__rdb_js(1, 2)'");
        assert_eq!(as_written("__rdb_js('i:', 'zz')"), "__rdb_js('i:', 'zz')");
    }

    #[test]
    fn a_field_keeps_both_texts_and_an_older_release_reads_the_first() {
        let up_to_nul = |field: &[u8]| {
            String::from_utf8(field[..field.iter().position(|b| *b == 0).unwrap()].to_vec()).unwrap()
        };
        let field = encode("CAST((b * 2) AS int)", Some("twice(b)"), 513);
        assert_eq!(field.len(), 513);
        assert_eq!(up_to_nul(&field), "CAST((b * 2) AS int)", "what 1.2.9 reads");
        assert_eq!(decode(&field).unwrap(), ("CAST((b * 2) AS int)".to_string(), Some("twice(b)".to_string())));
        // Too long together: the client's text alone.
        let long = "x".repeat(510);
        let field = encode(&long, Some("twice(b)"), 513);
        assert_eq!(up_to_nul(&field), "twice(b)");
        assert_eq!(decode(&field).unwrap(), ("twice(b)".to_string(), Some("twice(b)".to_string())));
        // One that calls nothing is stored byte for byte as it was.
        let mut before = vec![0u8; 513];
        before[..5].copy_from_slice(b"b > 0");
        assert_eq!(encode("b > 0", None, 513), before);
        assert_eq!(decode(&before).unwrap(), ("b > 0".to_string(), None));
        // Exactly full, and a field an older release filled.
        assert_eq!(decode(&encode(&"y".repeat(512), None, 513)).unwrap().0, "y".repeat(512));
        let both = 513 - 3 - "twice(b)".len();
        assert_eq!(decode(&encode(&"z".repeat(both), Some("twice(b)"), 513)).unwrap().1.as_deref(), Some("twice(b)"));
    }

    #[test]
    fn a_record_of_an_older_release_reads_back_the_call() {
        let stored = format!("CAST((__rdb_js('ii:-', '{}', CAST((b) AS int))) AS int)", hex("j_tax\nb\nreturn b"));
        let mut field = vec![0u8; 513];
        field[..stored.len()].copy_from_slice(stored.as_bytes());
        assert_eq!(decode(&field).unwrap(), (stored, Some("j_tax(b)".to_string())));
    }

    #[test]
    fn a_call_is_resolved_with_the_function_as_it_is() {
        let known = |body: &str| {
            let mut routines = HashMap::new();
            routines.insert("twice".to_string(), vec![sql_function("twice", "n", body)]);
            routines.insert("four".to_string(), vec![sql_function("four", "n", "SELECT twice(twice(n))")]);
            routines
        };
        let resolved = put_in(&known("SELECT n * 2"), "twice(b) > 0").unwrap().unwrap();
        assert!(resolved.contains("* 2") && !resolved.contains("twice"), "{resolved}");
        let resolved = put_in(&known("SELECT n * 3"), "twice(b) > 0").unwrap().unwrap();
        assert!(resolved.contains("* 3"), "{resolved}");
        let resolved = put_in(&known("SELECT n * 2"), "four(1) + twice(2)").unwrap().unwrap();
        assert!(!resolved.contains("four") && !resolved.contains("twice"), "{resolved}");
        assert_eq!(put_in(&known("SELECT n"), "b > 0").unwrap(), None);
        assert!(put_in(&known("SELECT n"), "twice(1, 2)").unwrap_err().contains("does not exist"));
        assert!(put_in(&known("SELECT twice(n)"), "twice(1)").unwrap_err().contains("calls itself"));
    }

    #[test]
    fn the_internal_call_is_refused_in_a_clients_text() {
        let call = format!("CAST((__rdb_js('ii:-', '{}', CAST((b) AS int))) AS int)", hex("j_tax\nb\nreturn b"));
        for sql in [
            format!("SELECT {call}"),
            "select __RDB_JS('i:', '00')".to_string(),
            "INSERT INTO t VALUES (\"__rdb_js\"('i:', '00'))".to_string(),
            "BEGIN PERFORM __rdb_js('i:', '00'); END".to_string(),
        ] {
            assert_eq!(client_text(&sql).unwrap_err().0, "42883", "{sql}");
        }
        // A dump of an older release's table: by the function's name.
        assert_eq!(
            client_text(&format!("ALTER TABLE t ADD CONSTRAINT c CHECK (({call} > 0))")).unwrap(),
            "ALTER TABLE t ADD CONSTRAINT c CHECK ((j_tax(b) > 0))"
        );
        // One that does not read as a call made by the rewrite.
        assert!(client_text("ALTER TABLE t ADD CHECK (__rdb_js('i:', 'zz') > 0)").is_err());
        // Named in a literal, it is only text.
        assert!(matches!(client_text("SELECT '__rdb_js(1)'"), Ok(Cow::Borrowed(_))));
        assert!(client_text("SELECT __rdb_ci_key(a) FROM t").is_ok());
    }

    #[test]
    fn a_declaration_is_told_from_a_statement_that_runs() {
        for sql in [
            "CREATE TABLE t (a INT DEFAULT f(1))",
            "create temp table if not exists t (a int check (f(a) > 0))",
            "ALTER TABLE t ADD COLUMN g INT GENERATED ALWAYS AS (f(a)) STORED",
            "CREATE UNIQUE INDEX i ON t (f(a))",
            "CREATE INDEX ON t (f(a))",
            "CREATE INDEX i ON t (a) WHERE f(a) > 0",
        ] {
            assert!(is_declaration(sql), "{sql}");
        }
        for sql in [
            "CREATE TABLE t AS SELECT f(1)",
            "ALTER TABLE t ALTER COLUMN a TYPE int USING f(a)",
            "CREATE UNIQUE INDEX i ON t (a) WHERE f(a) > 0",
            "INSERT INTO t VALUES (f(1))",
            "SELECT f(1)",
            "CREATE VIEW v AS SELECT f(1)",
        ] {
            assert!(!is_declaration(sql), "{sql}");
        }
    }
}
