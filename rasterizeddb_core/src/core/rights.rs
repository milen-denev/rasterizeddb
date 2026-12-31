//! The check where a relation is opened.
//!
//! A role's rights are asked by reading its statement's text
//! (`pgwire::privilege_statements`), and the executor's parsers read that
//! text again. This is the second check, made where a table is handed out
//! (`Database::table_for`, `Database::relation_for`, the express lane): a
//! statement of a role that does not administer carries what its first
//! check allowed ([`Rights`]), and a relation opened for it that is not
//! among them is refused with 42501.
//!
//! - **What is noted.** Each relation the privilege check allowed, with what
//!   for ([`Rights::note`]); a table the statement makes ([`made`]); the text
//!   of a statement that reads views or calls `SECURITY DEFINER` functions
//!   ([`Rights::lend`]), whose relations are looked up only when one is
//!   opened that nothing else explains.
//! - **What is asked at an open** ([`opens`], [`writes`]): the notes first,
//!   without waiting. Then, once a relation and statement, the catalogue:
//!   the engine's own names, the role's own right to the whole table, the
//!   parent of a partition, what a view or a function lends. Then refused.
//!   A right to write is none to read, but for the query a write finds its
//!   rows with ([`finding_rows_of`]). `LOCK TABLE` asks too ([`locks`]).
//! - **The engine's catalogues** are opened by its own steps
//!   ([`Step::Catalogue`]). A client's text that names one opens it only
//!   where a rewrite put it there (`names_catalogues`).
//! - **A describe** is held as well ([`Runs::describing`]): what it may not
//!   open it leaves unread. The catalogues describe views with no subquery
//!   answered at all ([`by_text`]).
//! - **Policies.** A table whose row-level security holds the role is
//!   refused when the statement's text was not held to it
//!   ([`Rights::note_held`]).
//! - **Where it applies.** Only inside [`held`], which the front ends put
//!   around what they hand to the executor. What a missing scope means is
//!   said once, at `OPENS`.
//! - **Names the engine made.** A session's temporary table is that
//!   session's in whatever it runs (a function's body, a trigger's, a `DO`
//!   block), and what a statement made for itself (a `WITH` item, a derived
//!   table, a set-returning function's rows, a catalogue view) that
//!   statement's: `Rights::is_anothers_temporary`. The rows of a PL/pgSQL
//!   loop, `NEW` and `OLD` are values in the text, and no relation.
//! - **What a refusal says**: the relation the client wrote
//!   (`Opens::told`). The log has the one that was opened.
//! - **Ways out.** Each is a [`Step`], named where it is taken.
//!
//! `RDB_RELATION_GUARD` is `refuse` (the default), `log` (the open is allowed
//! and logged) or `off`. Test builds also have `shadow`: every session is
//! watched, superusers' too, nothing is refused, and each open its
//! statement's text does not name is reported with the path that made it,
//! which is how an engine step without its mark is found.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc as StdArc;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};

use rclite::Arc;
use smallvec::SmallVec;

use crate::core::database::Database;
use crate::core::mvcc::TxId;
use crate::core::mvcc::table_locks::TableMode;
use crate::core::rql::privileges::{self, AclRow};

/// Its rows may be read.
pub(crate) const READ: u8 = 1;
pub(crate) const INSERT: u8 = 1 << 1;
pub(crate) const UPDATE: u8 = 1 << 2;
pub(crate) const DELETE: u8 = 1 << 3;
/// Its rows may be locked.
pub(crate) const LOCK: u8 = 1 << 4;
/// The table itself may be changed: its owner's, or made by the statement.
pub(crate) const CHANGE: u8 = 1 << 5;
/// The policies that hold the role are in the statement's text.
const HELD: u8 = 1 << 6;
/// No policy holds the role on it.
const FREE: u8 = 1 << 7;

pub(crate) const WRITES: u8 = INSERT | UPDATE | DELETE;
const ALL: u8 = READ | WRITES | LOCK | CHANGE;

/// How deep views and functions are followed, and partitions of partitions.
const DEPTH: usize = 32;

/// What an open needs of the notes.
#[derive(Clone, Copy, Debug)]
enum Need {
    /// The lock a table is opened under.
    Open(TableMode),
    /// Opened for reading by the write whose target it is, to find the rows
    /// to write ([`finding_rows_of`]).
    Find,
    /// Rows written by one verb: a lock does not say which.
    Write(u8),
    /// Locked by `LOCK TABLE`, and not opened.
    Lock(TableMode),
}

impl Need {
    /// Whether what is noted is enough. A right to write a table is none to
    /// read it, but for the rows the write itself finds. A text the engine
    /// wrote may carry a write out as another, and read what it writes
    /// (`engine_text`).
    fn met_by(self, bits: u8, engine_text: bool) -> bool {
        let enough = match self {
            Need::Open(TableMode::AccessShare) if engine_text => READ | WRITES | LOCK | CHANGE,
            Need::Open(TableMode::AccessShare) => READ | CHANGE,
            Need::Find => READ | WRITES | LOCK | CHANGE,
            Need::Open(TableMode::RowExclusive | TableMode::Share | TableMode::Exclusive) => WRITES | LOCK | CHANGE,
            Need::Open(TableMode::AccessExclusive) => CHANGE,
            // A `LOCK TABLE` of the engine's is for a table it was asked for.
            Need::Lock(_) if engine_text => return true,
            Need::Lock(TableMode::AccessShare) => READ | WRITES | LOCK | CHANGE,
            Need::Lock(_) => WRITES | LOCK | CHANGE,
            Need::Write(_) if engine_text => WRITES | CHANGE,
            Need::Write(verb) => verb | CHANGE,
        };
        bits & enough != 0
    }

    /// Whether rows are read or written under it, which policies hold.
    fn of_rows(self) -> bool {
        !matches!(self, Need::Open(TableMode::Share | TableMode::Exclusive | TableMode::AccessExclusive) | Need::Lock(_))
    }
}

/// What is known of the policies that may hold the statement's role.
#[derive(Clone, Copy, Default, PartialEq)]
enum Policies {
    #[default]
    Unasked,
    /// No table has row-level security on, or the role is exempt.
    NoneHold,
}

/// A text whose views and functions lend their owners' rights.
#[derive(Clone)]
struct Lent {
    sql: StdArc<str>,
    /// The relations it names itself are lent too.
    itself: bool,
    /// So is every relation any word of it names: a superuser wrote it.
    whole: bool,
}

#[derive(Clone, Default)]
struct Noted {
    relations: SmallVec<[(Box<str>, u8); 4]>,
    policies: Policies,
    lent: Vec<Lent>,
    /// The partitioned tables that were written out as their partitions.
    written_out: Vec<Box<str>>,
    /// The table a statement the engine wrote tests or changes the rows of
    /// ([`Rights::note_step_on`]).
    step_on: Option<Box<str>>,
    /// Every partition's parent, once it was asked for.
    parents: Option<StdArc<HashMap<String, String>>>,
}

/// What a statement's checks allowed its role. Kept by the session while the
/// statement runs, and shared with each part of it handed to the executor.
pub(crate) struct Rights {
    role: String,
    /// What the session names its temporary tables by.
    temp_session: u64,
    /// The checks were made of the statement's query before the views in it
    /// were written out ([`Rights::asked`]).
    asked: bool,
    noted: parking_lot::Mutex<Noted>,
}

impl Rights {
    /// Of a statement `role` runs in the session `temp_session` names its
    /// temporary tables by. Nothing is allowed yet.
    pub(crate) fn of(role: &str, temp_session: u64) -> StdArc<Rights> {
        StdArc::new(Rights {
            role: role.to_string(),
            temp_session,
            asked: false,
            noted: Default::default(),
        })
    }

    /// What is noted here, for a statement the engine makes of the query that
    /// was asked for: its text may name what the role may not read by itself
    /// (what a view reads), and is not asked for again.
    pub(crate) fn asked(&self) -> StdArc<Rights> {
        StdArc::new(Rights {
            role: self.role.clone(),
            temp_session: self.temp_session,
            asked: true,
            noted: parking_lot::Mutex::new(self.noted.lock().clone()),
        })
    }

    /// Whether the statement's text was asked for already ([`Rights::asked`]).
    pub(crate) fn is_asked(&self) -> bool {
        self.asked
    }

    pub(crate) fn is_of(&self, role: &str) -> bool {
        self.role == role
    }

    /// Whether `name` is the real name of another session's temporary table,
    /// or of a relation another statement running now made for itself.
    fn is_anothers_temporary(&self, name: &str) -> bool {
        match crate::core::rql::cte::temporary_session(name) {
            Some(session) => session != self.temp_session,
            None => crate::core::database::is_statement_scoped(name) && crate::core::cancel::is_temporary_of_another(name),
        }
    }

    /// Partitioned table `parent`, which the statement names, is written out
    /// as its partitions: a refusal of one of them names `parent`.
    pub(crate) fn note_written_out(&self, parent: &str) {
        let mut noted = self.noted.lock();
        if !noted.written_out.iter().any(|p| p.eq_ignore_ascii_case(parent)) {
            noted.written_out.push(parent.into());
        }
    }

    /// Relation `name` was allowed, for what `bits` say. Another session's
    /// temporary table never is, whoever's text names it.
    pub(crate) fn note(&self, name: &str, bits: u8) {
        if self.is_anothers_temporary(name) {
            return;
        }
        let mut noted = self.noted.lock();
        // Two relations never differ by case alone.
        match noted.relations.iter_mut().find(|(n, _)| n.eq_ignore_ascii_case(name)) {
            Some((_, had)) => *had |= bits,
            None => noted.relations.push((name.into(), bits)),
        }
    }

    /// The engine's own `SELECT` or `UPDATE` of `table`, whoever's it is, is a
    /// step of this statement until `None` is said: `bits` of the table are
    /// allowed, and its text's check does not ask for that one reference
    /// ([`Rights::steps_on`]).
    pub(crate) fn note_step_on(&self, table: Option<&str>, bits: u8) {
        if let Some(table) = table {
            self.note(table, bits);
        }
        self.noted.lock().step_on = table.map(Into::into);
    }

    pub(crate) fn steps_on(&self, name: &str) -> bool {
        self.noted.lock().step_on.as_deref().is_some_and(|table| table.eq_ignore_ascii_case(name))
    }

    /// The statement's text now holds the role to `name`'s policies.
    pub(crate) fn note_held(&self, name: &str) {
        self.note(name, HELD);
    }

    /// No policy holds the role on `name`.
    pub(crate) fn note_free(&self, name: &str) {
        self.note(name, FREE);
    }

    /// No table's policies hold the role.
    pub(crate) fn note_no_policy(&self) {
        self.noted.lock().policies = Policies::NoneHold;
    }

    /// `sql` passed its checks, and what the views it names and the `SECURITY
    /// DEFINER` functions it calls read is their owners' to allow.
    pub(crate) fn lend(&self, sql: &str) {
        self.lent(sql, false, false);
    }

    /// As [`Rights::lend`], for a query another role wrote, whose own
    /// relations are that role's to allow too; `whole` when it is a
    /// superuser's.
    pub(crate) fn lend_query(&self, sql: &str, whole: bool) {
        self.lent(sql, true, whole);
    }

    fn lent(&self, sql: &str, itself: bool, whole: bool) {
        let mut noted = self.noted.lock();
        if !noted.lent.iter().any(|l| *l.sql == *sql && l.itself == itself) {
            noted.lent.push(Lent { sql: sql.into(), itself, whole });
        }
    }

    fn bits(&self, name: &str) -> u8 {
        self.noted.lock().relations.iter().find(|(n, _)| n.eq_ignore_ascii_case(name)).map_or(0, |(_, bits)| *bits)
    }

    /// Whether the notes alone allow the open.
    fn allows(&self, name: &str, need: Need, engine_text: bool, asks_policies: bool) -> bool {
        let noted = self.noted.lock();
        let bits = noted.relations.iter().find(|(n, _)| n.eq_ignore_ascii_case(name)).map_or(0, |(_, bits)| *bits);
        need.met_by(bits, engine_text)
            && (!asks_policies || !need.of_rows() || noted.policies == Policies::NoneHold || bits & (HELD | FREE | CHANGE) != 0)
    }

    /// Whether the notes alone allow a client's read of table `name`: asked
    /// by the express lane, which waits for nothing.
    pub(crate) fn may_read_now(&self, name: &str) -> bool {
        mode() == Mode::Off || self.allows(name, Need::Open(TableMode::AccessShare), false, true)
    }
}

/// Why a part of a statement's work is not asked about: every way out of the
/// check there is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Step {
    /// The session's role administers.
    Administrator,
    /// A native statement with no connection: a caller inside the process,
    /// which has no role.
    NoSession,
    /// A front end's read of its own catalogue (`system_statement`).
    FrontEnd,
    /// DDL the engine wrote out for a statement that was asked.
    EngineDdl,
    /// The other side of a foreign key: read to check it, written by its
    /// `ON DELETE` and `ON UPDATE`.
    ForeignKey,
    /// The tables whose keys a DDL drops or checks again.
    ForeignKeyDdl,
    /// The tables a `VACUUM` visits, whose rights were asked by table.
    Vacuum,
    /// A ledger statement's tables, after the statement's own check, and the
    /// vault it writes.
    Ledger,
    /// A JSON column's shadow table, by its parent's rows.
    JsonShadow,
    /// The engine's reads and writes of its own catalogues.
    Catalogue,
    /// A table opened for its columns' types alone.
    #[cfg(feature = "columnar")]
    Shape,
    /// Rows a columnar table takes in as it is read.
    #[cfg(feature = "columnar")]
    ColumnarUpkeep,
}

/// What a statement handed to the executor is held to at each open.
#[derive(Clone)]
pub(crate) struct Opens {
    rights: StdArc<Rights>,
    database: Arc<Database>,
    tx: Option<TxId>,
    /// The text is the engine's own, a part of a statement that was asked.
    engine_text: bool,
    /// The text is held to the role's policies.
    asks_policies: bool,
    /// The table whose rows a write is finding ([`finding_rows_of`]).
    finding: Option<StdArc<str>>,
    /// The text, when a role is held to it and the name of a catalogue of
    /// the engine's may be in it.
    may_name_catalogues: Option<StdArc<str>>,
    /// The statement is described and not run ([`Runs::describing`]); set
    /// once an open was refused.
    describing: Option<StdArc<AtomicBool>>,
    #[cfg(any(test, feature = "test_tokens"))]
    statement: StdArc<str>,
}

impl Opens {
    /// Of `statement`, run in `tx` by the role `rights` are of.
    pub(crate) fn new(
        rights: StdArc<Rights>,
        database: &Arc<Database>,
        tx: Option<TxId>,
        engine_text: bool,
        asks_policies: bool,
        statement: &str,
    ) -> Opens {
        let may_name_catalogues = (!engine_text && names_catalogues(&rights, statement)).then(|| statement.into());
        #[cfg(any(test, feature = "test_tokens"))]
        if shadowing() {
            // All its text names is taken as allowed: what is left is what
            // the engine opened by itself.
            for word in crate::core::rql::lock_set::named_words(statement) {
                rights.note(&word.name, ALL);
            }
        }
        #[cfg(not(any(test, feature = "test_tokens")))]
        let _ = statement;
        Opens {
            rights,
            database: database.clone(),
            tx,
            engine_text,
            asks_policies,
            finding: None,
            may_name_catalogues,
            describing: None,
            #[cfg(any(test, feature = "test_tokens"))]
            statement: statement.into(),
        }
    }
}

impl Opens {
    /// For a front end's announced statement, which may name the catalogues.
    pub(crate) fn of_the_catalogues(self) -> Opens {
        Opens { may_name_catalogues: None, ..self }
    }
}

/// Whether `statement`, which a role is held to, may name a catalogue of the
/// engine's. Those its rewrites put there are noted: a masked read of the
/// roles, and what a rollup keeps of its table.
fn names_catalogues(rights: &Rights, statement: &str) -> bool {
    use crate::core::sql_scan::contains_ignore_ascii_case;
    if !contains_ignore_ascii_case(statement, b"rdb_") {
        return false;
    }
    let shows = crate::core::sql_scan::starts_with_keyword(statement.trim_start(), "SHOW");
    if shows || privileges::reads_masked_roles(statement) {
        rights.note(crate::auth::ROLE_TABLE, READ | FREE);
    }
    let store = crate::core::rql::rollups::STORE;
    if contains_ignore_ascii_case(statement, store.as_bytes()) {
        for r in crate::core::rql::lock_set::relation_references(statement) {
            if r.name.starts_with(store) && !r.is_written() {
                rights.note(&r.name, READ | FREE);
            }
        }
    }
    true
}

/// How a part of a statement is handed to the executor.
pub(crate) enum Runs {
    Asked(Opens),
    Unasked(Step),
}

impl Runs {
    /// For a statement that is described and not run. What it may not open
    /// it leaves unread, for the statement itself to be refused
    /// ([`left_unread`]).
    pub(crate) fn describing(self) -> Runs {
        match self {
            Runs::Asked(opens) => Runs::Asked(Opens { describing: Some(StdArc::default()), ..opens }),
            unasked => unasked,
        }
    }

    /// Whether `sql`, held to a role, names another session's temporary
    /// table, or another statement's own relation: not even its columns are
    /// the role's to be told.
    pub(crate) fn names_anothers_temporary(&self, sql: &str) -> bool {
        let Runs::Asked(opens) = self else { return false };
        let has = |prefix: &str| crate::core::sql_scan::contains_ignore_ascii_case(sql, prefix.as_bytes());
        (has(crate::core::rql::cte::TEMP_TABLE_PREFIX) || has(crate::core::rql::catalog_views::TEMP_PREFIX))
            && crate::core::rql::lock_set::named_words(sql).iter().any(|w| opens.rights.is_anothers_temporary(&w.name))
    }
}

tokio::task_local! {
    /// What the statement running here is held to.
    ///
    /// **What a missing scope means.** `None` is a statement, or a step of
    /// one, that [`Runs::Unasked`] named a reason for. No scope at all is
    /// work that is no role's: recovery, replication, a Raft apply,
    /// background work, the embedded API, a spawned task (only the engine's
    /// own work is spawned, and a scan's workers are given tables already
    /// opened), and the steps a front end takes between its hand-overs. An
    /// open there is not asked about, for there is no role to ask of.
    ///
    /// It is never leave for a client's statement. A front end that hands
    /// one, or a part of one, to the executor without [`held`] has a hole
    /// here, which nothing sees as it runs: so every hand-over is listed in
    /// `slots_source_tests` (`HAND_OVERS`, `NATIVE_HAND_OVERS`,
    /// `COLUMNAR_HAND_OVERS`), and a new one fails that test until it is put
    /// inside [`held`] and listed. A statement that noted nothing is held to
    /// notes that allow nothing, not left without a scope.
    static OPENS: Option<Opens>;
    /// Set while a query is described by its text alone ([`by_text`]).
    static BY_TEXT: ByText;
}

/// How a query is described by its text alone ([`by_text`]).
struct ByText {
    /// Whether a subquery that stands where the grammar takes only a constant
    /// is written as one of its type ([`stands_in`]).
    constants: bool,
    /// Whether a subquery was left unread.
    left: StdArc<AtomicBool>,
}

fn armed() -> bool {
    OPENS.try_with(Option::is_some).unwrap_or(false)
}

/// Whether a table of the statement described here was refused: a query of
/// it that failed is taken to have no rows, and is typed by its text.
pub(crate) fn left_unread() -> bool {
    if reads_nothing() {
        return true;
    }
    OPENS
        .try_with(|opens| opens.as_ref().and_then(|o| o.describing.as_ref()).is_some_and(|unread| unread.load(Ordering::Relaxed)))
        .unwrap_or(false)
}

/// Runs `fut`, a describe that answers no subquery, whoever asks: each is
/// typed by its text, as one [`left_unread`] is. For the catalogues, which
/// tell every role the columns of every view
/// (`pgwire::describe_by_text`). `left` is set when there was one; with
/// `constants` it may be written as a constant ([`stands_in`]).
pub(crate) fn by_text<F: Future>(constants: bool, left: StdArc<AtomicBool>, fut: F) -> impl Future<Output = F::Output> {
    BY_TEXT.scope(ByText { constants, left }, fut)
}

/// Whether a subquery left unread is written as some constant of its type
/// where it is an operand, not as a NULL: the second attempt at a query that
/// the first could not describe, some arguments being read as the text is
/// (`string_agg(s, (SELECT …))`, `doc ->> (SELECT …)`).
pub(crate) fn stands_in() -> bool {
    BY_TEXT.try_with(|by| by.constants).unwrap_or(false)
}

/// Whose statement is described here ([`Runs::describing`]): the writer of
/// its text (`functions::marked_for`).
pub(crate) fn described_role() -> Vec<String> {
    OPENS
        .try_with(|opens| opens.as_ref().filter(|o| o.describing.is_some()).map(|o| o.rights.role.clone()))
        .ok()
        .flatten()
        .into_iter()
        .collect()
}

/// Notes that a subquery was left unread, for [`by_text`]'s caller.
pub(crate) fn note_left() {
    let _ = BY_TEXT.try_with(|by| by.left.store(true, Ordering::Relaxed));
}

/// Whether what runs here is described by its text alone ([`by_text`]).
pub(crate) fn reads_nothing() -> bool {
    BY_TEXT.try_with(|_| ()).is_ok()
}

/// The role that the statement running here is held to, if it is to one.
pub(crate) fn role() -> Option<String> {
    OPENS.try_with(|opens| opens.as_ref().map(|opens| opens.rights.role.clone())).ok().flatten()
}

/// Runs `fut` as `runs` says. Not an `async fn`, so `fut` is stored once
/// (`owner::statement`); decided when called, which is where it is awaited.
pub(crate) fn held<F: Future>(runs: Runs, fut: F) -> impl Future<Output = F::Output> {
    use futures::future::Either;
    match runs {
        Runs::Asked(opens) => Either::Right(OPENS.scope(Some(opens), fut)),
        Runs::Unasked(step) if armed() => {
            log::trace!("relations opened for {step:?} are not asked about");
            Either::Right(OPENS.scope(None, fut))
        }
        Runs::Unasked(_) => Either::Left(fut),
    }
}

/// The future `make` gives, made and boxed in a frame that is gone before it
/// is polled. For [`held`] of a large one, a pass over the statement's text:
/// each move of a future by value may take its size in the frame it is moved
/// in, and the statement path's frame is there once for every trigger that
/// fires inside another.
#[inline(never)]
pub(crate) fn apart<F: Future>(make: impl FnOnce() -> F) -> Pin<Box<F>> {
    Box::pin(make())
}

/// Runs `fut`, a step of the engine's own inside a statement, unasked. Its
/// statements must hold nothing a client wrote but values.
pub(crate) fn engine_step<F: Future>(step: Step, fut: F) -> impl Future<Output = F::Output> {
    held(Runs::Unasked(step), fut)
}

/// Runs `fut`, a query the executor made to find the rows of `table` a write
/// is to write: that table is opened by the right to write it. The others
/// the query reads are asked about as they are.
pub(crate) fn finding_rows_of<F: Future>(table: &str, fut: F) -> impl Future<Output = F::Output> {
    use futures::future::Either;
    let opens = OPENS.try_with(Clone::clone).ok().flatten();
    match opens {
        Some(opens) => Either::Right(OPENS.scope(Some(Opens { finding: Some(table.into()), ..opens }), fut)),
        None => Either::Left(fut),
    }
}

/// New notes for a query that `role`, whose statement runs here, is asked for
/// by itself, its policies too: one that a column's `DEFAULT` or `CHECK`
/// holds, whose relations the statement does not name. `None` where nothing
/// is asked, or another role is.
pub(crate) fn notes_apart(role: &str) -> Option<StdArc<Rights>> {
    OPENS
        .try_with(|opens| opens.as_ref().filter(|o| o.rights.is_of(role)).map(|o| Rights::of(role, o.rights.temp_session)))
        .ok()
        .flatten()
}

/// Runs `fut`, the query `sql`, held to what was noted for it
/// ([`notes_apart`]); with no notes, to what the statement is held to.
pub(crate) fn held_apart<F: Future>(notes: Option<StdArc<Rights>>, sql: &str, fut: F) -> impl Future<Output = F::Output> {
    use futures::future::Either;
    let running = OPENS.try_with(Clone::clone).ok().flatten();
    match running.zip(notes) {
        Some((running, notes)) => {
            let opens = Opens::new(notes, &running.database, running.tx, false, true, sql);
            Either::Right(OPENS.scope(Some(Opens { describing: running.describing, ..opens }), fut))
        }
        None => Either::Left(fut),
    }
}

/// The rest of a check that has to wait. Boxed as a `dyn`: it reads the
/// catalogues through the executor, which opens tables.
pub(crate) type Asking = Pin<Box<dyn Future<Output = Result<(), String>> + Send>>;

/// Asked before table `name` is opened under `mode`, and before its lock is
/// waited for there. `None` when it may be. (A statement's whole lock set is
/// taken ahead: [`leave_out_unasked`].)
pub(crate) fn opens(database: &Database, name: &str, mode: TableMode) -> Option<Asking> {
    asked(database, name, Need::Open(mode))
}

/// Asked before rows of table `name` are written by `verb` ([`INSERT`],
/// [`UPDATE`] or [`DELETE`]). `None` when they may be.
pub(crate) fn writes(database: &Database, name: &str, verb: u8) -> Option<Asking> {
    asked(database, name, Need::Write(verb))
}

/// Asked before `LOCK TABLE` waits for the lock `mode` on table `name`.
/// `None` when it may.
pub(crate) fn locks(database: &Database, name: &str, mode: TableMode) -> Option<Asking> {
    asked(database, name, Need::Lock(mode))
}

fn asked(database: &Database, name: &str, need: Need) -> Option<Asking> {
    let (opens, need) = unsettled(database, name, need)?;
    let here = opens.database.id == database.id;
    let name = name.to_string();
    Some(Box::pin(OPENS.scope(None, async move { opens.ask(here, &name, need).await })))
}

/// What the running statement is held to, and what it needs of table `name`,
/// when its notes do not allow that; `None` when they do, or nothing is
/// asked here.
fn unsettled(database: &Database, name: &str, need: Need) -> Option<(Opens, Need)> {
    OPENS
        .try_with(|opens| {
            let opens = opens.as_ref().filter(|_| mode() != Mode::Off)?;
            let need = match (need, &opens.finding) {
                (Need::Open(TableMode::AccessShare), Some(target)) if target.eq_ignore_ascii_case(name) => Need::Find,
                _ => need,
            };
            let settled = opens.database.id == database.id
                && opens.rights.allows(name, need, opens.engine_text, opens.asks_policies);
            (!settled).then(|| (opens.clone(), need))
        })
        .ok()
        .flatten()
}

/// Leaves out of `set`, the locks a statement's text says it takes, the
/// tables its role may not open: their locks are not waited for, and the
/// open itself says so, if it is made (a name in the set may be an alias).
/// `None` when nothing has to be asked.
pub(crate) fn leave_out_unasked<'a>(
    database: &'a Database,
    set: &'a mut Vec<(String, TableMode)>,
) -> Option<Pin<Box<dyn Future<Output = ()> + Send + 'a>>> {
    if !armed() || mode() != Mode::Refuse {
        return None;
    }
    let there = move |name: &str| database.has_table(name) || database.is_partitioned(name);
    if !set.iter().any(|(name, mode)| there(name) && unsettled(database, name, Need::Open(*mode)).is_some()) {
        return None;
    }
    Some(Box::pin(async move {
        let mut kept = Vec::with_capacity(set.len());
        for (name, mode) in std::mem::take(set) {
            let asking = match there(&name) {
                true => unsettled(database, &name, Need::Open(mode)),
                false => None,
            };
            let allowed = match asking {
                Some((opens, need)) => {
                    let here = opens.database.id == database.id;
                    matches!(OPENS.scope(None, opens.missing(here, &name, need)).await, Ok(None))
                }
                None => true,
            };
            if allowed {
                kept.push((name, mode));
            }
        }
        *set = kept;
    }))
}

/// The running statement made table `name`, or gave a table that name.
pub(crate) fn made(name: &str) {
    let _ = OPENS.try_with(|opens| {
        if let Some(opens) = opens {
            opens.rights.note(name, CHANGE);
        }
    });
}

/// Why an open is refused.
#[derive(Clone, Copy, Debug)]
enum Why {
    NotAsked,
    Policies,
}

/// What the client is told of a refused open of table `told` ([`Opens::told`]);
/// with no name for one the engine made and the client did not write. When it could
/// not be asked about (a cancel, a lock's timeout, a write conflict) it is
/// refused as that, by its own code, which a client may try again.
fn refusal(told: Option<&str>, why: Result<Why, String>) -> String {
    match why {
        Ok(_) => match told {
            Some(name) => format!("permission denied for table {name}"),
            None => "permission denied for a relation this statement uses".to_string(),
        },
        Err(e) => e,
    }
}

impl Opens {
    async fn ask(&self, here: bool, name: &str, need: Need) -> Result<(), String> {
        #[cfg(any(test, feature = "test_tokens"))]
        if shadowing() {
            self.rights.note(name, ALL);
            test_hooks::report(name, need, &self.statement);
            return Ok(());
        }
        let refused = match self.missing(here, name, need).await {
            Ok(None) => return Ok(()),
            Ok(Some(why)) => Ok(why),
            Err(e) => Err(e),
        };
        if let Some(unread) = &self.describing
            && mode() != Mode::Log
        {
            unread.store(true, Ordering::Relaxed);
            return Err(refusal(self.told(here, name).await.as_deref(), refused));
        }
        log::warn!(
            "relation guard: role \"{}\" opened \"{name}\" ({need:?}), which its statement was not allowed ({refused:?})",
            self.rights.role
        );
        #[cfg(any(test, feature = "test_tokens"))]
        test_hooks::report(name, need, &self.statement);
        if mode() == Mode::Log {
            // Said once a statement.
            self.rights.note(name, ALL | FREE);
            return Ok(());
        }
        Err(refusal(self.told(here, name).await.as_deref(), refused))
    }

    /// The name a client is told a refused open of `name` by: of a partition
    /// reached through a table it wrote, that table's; `None` for a name the
    /// engine made.
    async fn told(&self, here: bool, name: &str) -> Option<String> {
        if !here {
            return None;
        }
        let key = self.database.resolve_key(name).unwrap_or_else(|| name.to_string());
        let written_out = self.rights.noted.lock().written_out.clone();
        if !written_out.is_empty() {
            let parents = self.parents(&key).await.ok()?;
            // (The outermost: one between may be the engine's to have written.)
            let written = above(&parents, &key).into_iter().rev().find(|parent| written_out.iter().any(|w| w.eq_ignore_ascii_case(parent)));
            if written.is_some() {
                return written;
            }
        }
        if privileges::is_protected_catalog(&key) {
            return None;
        }
        if privileges::has_an_engines_name(&key) {
            // A client's own table may begin as those do: it has an owner.
            let acl = privileges::load_settled(&self.database, self.tx).await.ok()?;
            privileges::owner_of(&acl, &key)?;
        }
        Some(key)
    }

    /// What of `need` nothing allows; `None`, and noted, when it is allowed.
    async fn missing(&self, here: bool, name: &str, need: Need) -> Result<Option<Why>, String> {
        if !here {
            // The engine reads another database only for its catalogues.
            let catalogue = privileges::has_an_engines_name(name) || name == crate::auth::ROLE_TABLE;
            return Ok((!catalogue).then_some(Why::NotAsked));
        }
        let database = &self.database;
        let rights = &self.rights;
        let key = database.resolve_key(name).unwrap_or_else(|| name.to_string());
        let met = |bits: u8| need.met_by(bits, self.engine_text);
        let acl = privileges::load_settled(database, self.tx).await?;
        let mut bits = rights.bits(&key);
        if !met(bits) {
            bits |= self.of_role(&acl, &key, need);
        }
        let mut parents = None;
        if !met(bits) {
            let read = self.parents(&key).await?;
            // What allows a parent allows its partitions.
            let mut wanted = above(&read, &key);
            for parent in &wanted {
                bits |= rights.bits(parent) & (ALL | HELD) | self.of_role(&acl, parent, need);
                if met(bits) {
                    break;
                }
            }
            // (What a view or a function names is lent, but for another
            // session's temporary table: no owner of theirs was asked.)
            if !met(bits) && !rights.is_anothers_temporary(&key) {
                wanted.push(key.clone());
                bits |= self.lends(&acl, &wanted, need).await?;
            }
            parents = Some(read);
        }
        if !met(bits) {
            return Ok(Some(Why::NotAsked));
        }
        if privileges::is_protected_catalog(&key) {
            // The engine's step alone, never the statement's from here on.
            return Ok(None);
        }
        rights.note(&key, bits);
        if !key.eq_ignore_ascii_case(name) {
            rights.note(name, bits);
        }
        if !self.asks_policies || !need.of_rows() || bits & (HELD | FREE | CHANGE) != 0 {
            return Ok(None);
        }
        use crate::core::rql::policies;
        if !policies::may_hold(&acl, &rights.role) {
            rights.note_no_policy();
            return Ok(None);
        }
        let parents = match parents {
            Some(read) => read,
            None => self.parents(&key).await?,
        };
        let settled = if !policies::holds(&acl, &parents, &rights.role, &key) {
            FREE
        } else if above(&parents, &key).iter().any(|parent| rights.bits(parent) & HELD != 0) {
            HELD
        } else {
            return Ok(Some(Why::Policies));
        };
        rights.note(&key, settled);
        rights.note(name, settled);
        Ok(None)
    }

    /// What the role may do with `name` by itself, on the whole of it: a
    /// grant on some of its columns is only the statement's check to weigh.
    fn of_role(&self, acl: &[AclRow], name: &str, need: Need) -> u8 {
        use crate::core::rql::cte;
        let role = self.rights.role.as_str();
        let mut bits = 0;
        // A session's temporary table is no other's.
        if let Some(session) = cte::temporary_session(name) {
            if session == self.rights.temp_session {
                return ALL | FREE;
            }
        } else if self.rights.is_anothers_temporary(name) {
            return 0;
        } else if privileges::open_to_all(acl, name) {
            bits = READ | WRITES | LOCK;
        } else if crate::pgwire::privilege_statements::not_asked(acl, name) {
            // The engine's own names. The catalogue guard keeps clients off
            // those that are not theirs to read, and no text a client wrote
            // opens one by naming it.
            return if self.is_named_catalogue(name) { 0 } else { ALL | FREE };
        }
        if name == crate::auth::ROLE_TABLE {
            // (Masked in a client's text, which is noted.)
            return if self.is_named_catalogue(name) { 0 } else { READ | FREE };
        }
        for (privilege, bit) in [("SELECT", READ), ("INSERT", INSERT), ("UPDATE", UPDATE | LOCK), ("DELETE", DELETE)] {
            if privileges::allows(acl, role, name, privilege) {
                bits |= bit;
            }
        }
        // Said of a table's change only: its owner may be held to policies.
        if !need.of_rows() && privileges::owns(acl, role, name) {
            bits |= CHANGE;
        }
        bits
    }

    /// Whether `name` is a catalogue of the engine's which the statement's
    /// text has, so that the text may be what opens it.
    fn is_named_catalogue(&self, name: &str) -> bool {
        privileges::is_protected_catalog(name)
            && self
                .may_name_catalogues
                .as_deref()
                .is_some_and(|text| crate::core::sql_scan::contains_ignore_ascii_case(text, name.as_bytes()))
    }

    /// Every partition's parent, to look for `name`'s. What an earlier open
    /// of the statement read is read again when it has none for `name`: the
    /// statement may have made that partition since.
    async fn parents(&self, name: &str) -> Result<StdArc<HashMap<String, String>>, String> {
        let known = self.rights.noted.lock().parents.clone();
        if let Some(parents) = known
            && parents.contains_key(&name.to_ascii_lowercase())
        {
            return Ok(parents);
        }
        let parents = StdArc::new(crate::core::rql::policies::all_parents(&self.database, self.tx).await?);
        self.rights.noted.lock().parents = Some(parents.clone());
        Ok(parents)
    }

    /// What the views the statement reads and the functions it calls lend of
    /// a relation, by any name of `wanted` (its own, its parents'): their
    /// owners' rights were asked with the statement, and only which
    /// relations they reach is read here.
    async fn lends(&self, acl: &[AclRow], wanted: &[String], need: Need) -> Result<u8, String> {
        use crate::core::rql::read_as::Temporaries;
        use crate::core::rql::{functions, lock_set, views};
        struct Text {
            sql: String,
            /// The body before its rewrites, when they change it: its calls
            /// are put in before them.
            plain: Option<String>,
            bits: u8,
            itself: bool,
            whole: bool,
            /// Which of the session's temporary views the bodies it calls read.
            temporaries: Temporaries,
            depth: usize,
        }
        let (database, tx) = (&self.database, self.tx);
        let lent = self.rights.noted.lock().lent.clone();
        // What a client's own text names is the role's right to have: a
        // relation it names that its check did not read is lent by nothing.
        for text in lent.iter().filter(|l| !l.itself) {
            if lock_set::stands_as_a_relation(&text.sql, wanted)
                && !references(&text.sql).iter().any(|r| wanted.iter().any(|w| r.name.eq_ignore_ascii_case(w)))
            {
                return Ok(0);
            }
        }
        let mut walk: Vec<Text> = lent
            .into_iter()
            .map(|l| Text { sql: l.sql.to_string(), plain: None, bits: 0, itself: l.itself, whole: l.whole, temporaries: Temporaries::Seen, depth: 0 })
            .collect();
        let mut seen: HashSet<(String, u8)> = HashSet::new();
        let mut out = 0;
        while let Some(text) = walk.pop() {
            if text.depth > DEPTH {
                continue;
            }
            let read = match text.itself {
                true => lock_set::relation_references(&text.sql),
                false => references(&text.sql),
            };
            let columns = match text.whole {
                true => self.columns_of(&read),
                false => HashSet::new(),
            };
            // (No view of those names is read, `views::expand`.)
            let (mut catalogues, mut others) = (HashSet::new(), HashSet::new());
            for r in &read {
                match text.sql.get(r.span.clone()).is_some_and(crate::core::rql::catalog_views::is_the_catalogues) {
                    true => catalogues.insert(r.name.clone()),
                    false => others.insert(r.name.clone()),
                };
            }
            let mut named: Vec<(String, u8)> = read
                .into_iter()
                .map(|r| {
                    let used = match (r.is_written(), r.locking) {
                        (true, _) => WRITES | LOCK,
                        (false, true) => READ | LOCK,
                        (false, false) => READ,
                    };
                    (r.name, text.bits | used)
                })
                .collect();
            if text.whole {
                // (Not a word that is a column's, or a name the query gives.)
                named.extend(
                    lock_set::named_words(&text.sql)
                        .into_iter()
                        .filter(|w| !w.alias && !w.qualifier && !columns.contains(&w.name.to_ascii_lowercase()))
                        .map(|w| (w.name, text.bits | READ | LOCK)),
                );
            }
            if text.itself {
                out |= named
                    .iter()
                    .filter(|(n, _)| wanted.iter().any(|w| n.eq_ignore_ascii_case(w)))
                    .fold(0, |bits, (_, b)| bits | b);
                if need.met_by(out, self.engine_text) {
                    return Ok(out);
                }
            }
            if views::may_name_a_view(database, &text.sql).await {
                let mut names: Vec<String> = named.iter().map(|(n, _)| n.clone()).filter(|n| !catalogues.contains(n) || others.contains(n)).collect();
                names.sort();
                names.dedup();
                for view in views::load(database, Some(&names), tx).await? {
                    let bits = named.iter().filter(|(n, _)| n.eq_ignore_ascii_case(&view.name)).fold(0, |bits, (_, b)| bits | b);
                    if !seen.insert((format!("view {}", view.name), bits)) {
                        continue;
                    }
                    let whole = self.is_superusers(acl, &view.name).await;
                    let definition = functions::marked_for_owner_of(database, view.definition, acl, &view.name, tx).await?;
                    walk.push(Text { sql: definition, plain: None, bits, itself: true, whole, temporaries: text.temporaries, depth: text.depth + 1 });
                }
            }
            for sql in text.plain.iter().chain([&text.sql]) {
                if !functions::may_call_a_routine(database, sql).await {
                    continue;
                }
                // Functions of one name that the types they are given tell
                // apart: each call under the name of the one it means, or
                // the reads of another's body would count as the statement's.
                let mut by_type = false;
                for called in functions::called_with(database, sql) {
                    by_type |= crate::core::rql::overloads::told_by_type(&functions::load(database, Some(&called.name), tx).await?);
                }
                let meant = match by_type {
                    // (One that cannot be told fails in the statement too.)
                    true => match apart(|| functions::named_calls(database, sql, tx)).await {
                        Ok(meant) => meant,
                        Err(_) => continue,
                    },
                    false => None,
                };
                let sql = meant.as_ref().unwrap_or(sql);
                for called in functions::called_with(database, sql) {
                    // The one of its name the call is of, and its body as it
                    // is put in, both as the statement's check read them.
                    // (A body run as statements of its own is asked about as
                    // its owner's, with notes of its own.)
                    let routines = functions::load(database, Some(&called.name), tx).await?;
                    let Some(routine) = functions::called_function(database, &routines, &called, acl, tx).await else { continue };
                    let key = crate::core::rql::routine_rights::key_for(acl, routine);
                    let definer = privileges::is_definer(acl, &key);
                    // (The body of any other a client's text calls was put in
                    // it, and asked about, as the client's.)
                    if !definer && !text.itself {
                        continue;
                    }
                    let whole = if definer { self.is_superusers(acl, &key).await } else { text.whole };
                    if !seen.insert((format!("{key}/{}", called.args), u8::from(whole))) {
                        continue;
                    }
                    let Some(body) = functions::query_put_in(routine) else { continue };
                    let body = functions::marked_for_owner_of(database, body, acl, &key, tx).await?;
                    // (With its temporary views as its check named them.)
                    let body = crate::pgwire::privilege_statements::with_temporaries(database, routine, body, text.temporaries);
                    let temporaries = if routine.temporaries_last() { Temporaries::Unseen } else { text.temporaries };
                    let sql = crate::pgwire::privilege_statements::as_it_runs(database, &body);
                    let plain = (sql != body).then_some(body);
                    walk.push(Text { sql, plain, bits: 0, itself: true, whole, temporaries, depth: text.depth + 1 });
                }
            }
        }
        Ok(out)
    }

    /// The columns of the tables among `read`, in lower case.
    fn columns_of(&self, read: &[crate::core::rql::lock_set::RelationRef]) -> HashSet<String> {
        let mut out = HashSet::new();
        for r in read {
            if let Some(view) = self.database.schema_view(&r.name) {
                out.extend(view.schema().fields.iter().filter(|f| !f.is_deleted).map(|f| f.name.to_ascii_lowercase()));
            }
        }
        out
    }

    async fn is_superusers(&self, acl: &[AclRow], key: &str) -> bool {
        match privileges::owner_of(acl, key) {
            Some(owner) => crate::auth::lookup_role_in(&self.database, owner, self.tx).await.is_some_and(|r| r.is_superuser),
            None => false,
        }
    }
}

/// The relations a client's text names, as its check read them.
fn references(sql: &str) -> Vec<crate::core::rql::lock_set::RelationRef> {
    #[allow(unused_mut)]
    let mut read = crate::core::rql::lock_set::relation_references(sql);
    // Those of a declaration's expressions, a domain's among them, which its
    // check read each by itself.
    let (queries, source) = crate::core::rql::lock_set::declared_queries(sql);
    if !source {
        read.extend(queries.iter().flat_map(|query| crate::core::rql::lock_set::relation_references(query)));
    }
    #[cfg(any(test, feature = "test_tokens"))]
    read.retain(|r| !test_hooks::passed_over(&r.name));
    read
}

/// The parents above partition `name` in `parents`, nearest first.
fn above(parents: &HashMap<String, String>, name: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let mut at = name.to_ascii_lowercase();
    while out.len() < DEPTH
        && let Some(parent) = parents.get(&at)
    {
        out.push(parent.clone());
        at = parent.to_ascii_lowercase();
    }
    out
}

/// What a refusal does (`RDB_RELATION_GUARD`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum Mode {
    Refuse = 0,
    Log = 1,
    Off = 2,
    #[cfg(any(test, feature = "test_tokens"))]
    Shadow = 3,
}

const UNREAD: u8 = u8::MAX;
static MODE: AtomicU8 = AtomicU8::new(UNREAD);

/// `said`, the variable's value: anything it does not know refuses.
fn mode_of(said: Option<&str>) -> Mode {
    match said.map(|s| s.trim().to_ascii_lowercase()).as_deref() {
        Some("log") => Mode::Log,
        Some("off") => Mode::Off,
        #[cfg(any(test, feature = "test_tokens"))]
        Some("shadow") => Mode::Shadow,
        _ => Mode::Refuse,
    }
}

pub(crate) fn mode() -> Mode {
    match MODE.load(Ordering::Relaxed) {
        0 => Mode::Refuse,
        1 => Mode::Log,
        2 => Mode::Off,
        #[cfg(any(test, feature = "test_tokens"))]
        3 => Mode::Shadow,
        _ => {
            let read = mode_of(std::env::var("RDB_RELATION_GUARD").ok().as_deref());
            if read != Mode::Refuse {
                log::warn!("RDB_RELATION_GUARD: a relation opened for a role without the right to it is not refused ({read:?})");
            }
            MODE.store(read as u8, Ordering::Relaxed);
            read
        }
    }
}

/// Whether superusers' statements are watched as well.
pub(crate) fn shadowing() -> bool {
    #[cfg(any(test, feature = "test_tokens"))]
    {
        mode() == Mode::Shadow
    }
    #[cfg(not(any(test, feature = "test_tokens")))]
    {
        false
    }
}

#[cfg(any(test, feature = "test_tokens"))]
pub(crate) mod test_hooks {
    use super::Need;

    /// Tables the checks made of a statement's text pass over, so that a test
    /// meets the check made as they are opened. For the life of the process:
    /// a test takes a name no other has.
    static PASSED_OVER: parking_lot::RwLock<Vec<String>> = parking_lot::RwLock::new(Vec::new());

    #[cfg(test)]
    pub(crate) fn pass_over(name: &str) {
        PASSED_OVER.write().push(name.to_string());
    }

    pub(crate) fn passed_over(name: &str) -> bool {
        PASSED_OVER.read().iter().any(|n| n.eq_ignore_ascii_case(name))
    }

    /// Writes the relation, the statement and the path that opened it to
    /// `RDB_RELATION_GUARD_FILE`, or to standard error: each path once.
    pub(super) fn report(name: &str, need: Need, statement: &str) {
        static SEEN: parking_lot::Mutex<Option<std::collections::HashSet<String>>> = parking_lot::Mutex::new(None);
        let trace = std::backtrace::Backtrace::force_capture().to_string();
        let path: Vec<&str> = trace
            .lines()
            .map(str::trim)
            .filter(|l| l.contains("rasterizeddb") && !l.starts_with("at ") && !l.contains("::rights::"))
            // (Without the frame's number.)
            .map(|l| l.split_once(": ").map_or(l, |(_, frame)| frame))
            .take(12)
            .collect();
        let path = path.join("\n    ");
        if !SEEN.lock().get_or_insert_with(Default::default).insert(format!("{need:?} {path}")) {
            return;
        }
        let shown: String = statement.chars().take(400).collect();
        let entry = format!("relation guard: \"{name}\" ({need:?}) in: {shown}\n    {path}\n");
        let written = std::env::var_os("RDB_RELATION_GUARD_FILE").is_some_and(|file| {
            use std::io::Write;
            std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(file)
                .and_then(|mut f| f.write_all(entry.as_bytes()))
                .is_ok()
        });
        if !written {
            eprint!("{entry}");
        }
    }
}

#[cfg(test)]
#[path = "rights_tests.rs"]
mod tests;
